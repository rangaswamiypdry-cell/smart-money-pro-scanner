'use strict';

// SMART TRADE BTST PRO
// PART 1 - CONFIGURATION + UPSTOX API

const http = require('http');

const CONFIG = {
  VERSION: 'SMART_TRADE_BTST_PRO',

  TIMEFRAME: 5,

  EMA_FAST: 9,
  EMA_SLOW: 15,

  VOLUME_PERIOD: 20,
  VOLUME_MULTIPLIER: 1.5,

  MIN_CONDITIONS: 5,

  SCAN_LIMIT: 220,
  CONCURRENCY: 3,

  ATR_PERIOD: 14,
  SL_ATR: 1.5,

  TARGET1_RR: 1.5,
  TARGET2_RR: 2.5,

  INDEX_MIN_DELTA: 0.30,
  INDEX_MAX_DELTA: 0.40,

  MAX_SPREAD: 2,

  PORT: process.env.PORT || 10000
};

const TOKEN = process.env.UPSTOX_ACCESS_TOKEN;

const BASE = 'https://api.upstox.com';

const MASTER_URL =
  'https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz';

const state = {
  instruments: [],
  stocks: [],
  indexes: [],
  options: [],
  signals: [],
  errors: [],

  lastAlerts: new Map(),
  lastIndexOi: new Map(),

  lastScan: null,
  running: false
};

// ---------- API ----------

const sleep = ms =>
  new Promise(resolve => setTimeout(resolve, ms));

let apiQueue = Promise.resolve();
let nextApiTime = 0;

async function waitForApiSlot() {

  const slot = apiQueue.then(async () => {

    const wait = Math.max(
      0,
      nextApiTime - Date.now()
    );

    if (wait > 0) {
      await sleep(wait);
    }

    nextApiTime = Date.now() + 250;

  });

  apiQueue = slot.catch(() => {});

  await slot;
}

async function api(path) {

  if (!TOKEN) {
    throw new Error(
      'UPSTOX_ACCESS_TOKEN missing'
    );
  }

  for (let attempt = 0; attempt < 3; attempt++) {

    await waitForApiSlot();

    const response = await fetch(BASE + path, {

      headers: {
        Authorization: `Bearer ${TOKEN}`,
        Accept: 'application/json'
      },

      signal: AbortSignal.timeout(20000)

    });

    if (response.status === 429) {

      const retryAfter =
        response.headers.get('retry-after');

      const seconds = Number(retryAfter);

      const backoff = [30000, 60000, 120000];

      const delay = retryAfter === null
        ? backoff[attempt]
        : Number.isFinite(seconds)
          ? seconds * 1000
          : Date.parse(retryAfter) - Date.now();

      const wait = Math.max(
        backoff[attempt],
        Number.isFinite(delay) ? delay : 0
      );

      console.log(
        '[API BACKOFF]',
        wait / 1000,
        'seconds'
      );

      nextApiTime = Math.max(
        nextApiTime,
        Date.now() + wait
      );

      console.log('[API RATE LIMIT] RETRY');

      continue;
    }

    const data = await response.json();

    if (!response.ok || data.status === 'error') {

      throw new Error(
        JSON.stringify(data)
      );

    }

    return data;
  }

  throw new Error(
    'API RATE LIMIT RETRY FAILED'
  );
}

// ---------- DATE ----------

function istDate(date = new Date()) {

  return new Intl.DateTimeFormat('en-CA', {

    timeZone: 'Asia/Kolkata',

    year: 'numeric',
    month: '2-digit',
    day: '2-digit'

  }).format(date);
}

function expiryOf(value) {

  if (typeof value === 'number') {

    return istDate(new Date(value));

  }

  return String(value || '').slice(0, 10);
}

// ---------- PART 2 START ----------
// NSE F&O STOCKS ONLY
// UPSTOX INSTRUMENT MASTER

async function loadInstruments() {

   const response = await fetch(
    'https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz',
    {
      signal: AbortSignal.timeout(60000)
    }
  );

  if (!response.ok) {
    throw new Error(
      'NSE instrument download failed'
    );
  }

  const { Readable } = require('stream');
  const zlib = require('zlib');

  const stream = Readable
    .fromWeb(response.body)
    .pipe(zlib.createGunzip());

  stream.setEncoding('utf8');

  const records = [];

  let depth = 0;
  let inString = false;
  let escaped = false;
  let item = '';

  for await (const chunk of stream) {

    for (const ch of chunk) {

      if (depth === 0) {

        if (ch !== '{') continue;

        depth = 1;
        item = '{';
        continue;

      }

      item += ch;

      if (inString) {

        if (escaped) {
          escaped = false;
        } else if (ch === '\\') {
          escaped = true;
        } else if (ch === '"') {
          inString = false;
        }

        continue;

      }

      if (ch === '"') {
        inString = true;
      } else if (ch === '{') {
        depth++;
      } else if (ch === '}') {
        depth--;
      }

      if (depth === 0) {

        const x = JSON.parse(item);

        if (
          x.segment === 'NSE_FO' &&
          x.underlying_type === 'EQUITY' &&
          ['FUT', 'CE', 'PE'].includes(
            x.instrument_type
          ) &&
          expiryOf(x.expiry) >= istDate()
        ) {

          records.push(x);

        }

        item = '';

      }

    }

  }

  console.log(
    '[NSE FILTERED RECORDS]',
    records.length
  );

  console.log(
    '[RAM USAGE MB]',
    Math.round(
      process.memoryUsage().rss / 1048576
    )
  ); 

  const today = istDate();

  // ---------- STOCK FUTURES ONLY ----------

  const futures = records.filter(x =>

    x.segment === 'NSE_FO' &&

    x.instrument_type === 'FUT' &&

    x.underlying_type === 'EQUITY' &&

    x.underlying_symbol &&

    x.instrument_key &&

    x.underlying_key &&

    x.underlying_key.startsWith('NSE_EQ|') &&

    x.expiry &&

    expiryOf(x.expiry) >= today

  );

  // ---------- NEAREST FUTURES ----------

  const nearest = new Map();

  for (const item of futures) {

    const symbol = item.underlying_symbol;

    const old = nearest.get(symbol);

    if (
      !old ||
      expiryOf(item.expiry) <
      expiryOf(old.expiry)
    ) {

      nearest.set(symbol, item);

    }
  }

  state.stocks = [...nearest.values()];

  // ---------- DISABLE INDEX ----------

  state.indexes = [];

  // ---------- STOCK UNDERLYING KEYS ----------

  const stockKeys = new Set(

    state.stocks.map(
      x => x.underlying_key
    )

  );

  // ---------- STOCK CE / PE OPTIONS ----------

  state.options = records.filter(x =>

    x.segment === 'NSE_FO' &&

    x.underlying_type === 'EQUITY' &&

    ['CE', 'PE'].includes(
      x.instrument_type
    ) &&

    stockKeys.has(x.underlying_key) &&

    x.instrument_key &&

    Number(x.strike_price) > 0 &&

    Number(x.lot_size) > 0 &&

    x.expiry &&

    expiryOf(x.expiry) > today

  );

  state.instruments = [
    ...state.stocks,
    ...state.options
  ];

  if (!state.stocks.length ||
      !state.options.length) {

    throw new Error(
      'NSE F&O instruments not available'
    );

  }

  console.log(

    '[BTST NSE F&O STOCKS]',

    state.stocks.length

  );

  console.log(

    '[BTST OPTION CONTRACTS]',

    state.options.length

  );

  console.log(
    '[INDEX SCANNER DISABLED]'
  );

  console.log(
    '[UPSTOX INSTRUMENT MASTER READY]'
  );

  return {

    stocks: state.stocks.length,

    indexes: 0,

    options: state.options.length,

    dataSource: 'UPSTOX'

  };

}

// ---------- BTST STOCK UNIVERSE ----------

function getBTSTStocks() {

  return state.stocks.map(x => ({

    symbol: x.underlying_symbol,

    name: x.name,

    marketType: 'STOCK',

    instrumentKey: x.instrument_key,

    underlyingKey: x.underlying_key,

    futureExpiry: expiryOf(x.expiry),

    lotSize: Number(x.lot_size),

    source: x

  }));

}

// ---------- PART 3 START ----------

// ---------- COMPLETED CANDLES ----------

function normalizeCandles(rows) {

  const now = Date.now();
  const unique = new Map();

  for (const c of rows || []) {

    const time = new Date(c[0]).getTime();

    if (!Number.isFinite(time)) continue;

    // Completed 5-minute candles only

    if (time + 300000 > now) continue;

    unique.set(time, {

      time: c[0],

      open: Number(c[1]),
      high: Number(c[2]),
      low: Number(c[3]),
      close: Number(c[4]),

      volume: c[5] == null
        ? null : Number(c[5]),

      oi: c[6] == null
        ? null : Number(c[6])

    });

  }

  return [...unique.values()].sort(
    (a, b) =>
      new Date(a.time) - new Date(b.time)
  );

}

// ---------- LIVE 5 MINUTE CANDLES ----------

async function getCandles(instrumentKey) {

  const key = encodeURIComponent(
    instrumentKey
  );

  const response = await api(

    `/v3/historical-candle/intraday/${key}/minutes/5`

  );

  return normalizeCandles(
    response.data?.candles || []
  ).filter(c =>

    istDate(new Date(c.time)) === istDate()

  );

}

// ---------- EMA ----------

function EMA(values, period) {

  if (values.length < period) return null;

  const k = 2 / (period + 1);

  let result = values
    .slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {

    result =
      values[i] * k +
      result * (1 - k);

  }

  return result;

}

// ---------- AVERAGE ----------

function average(values) {

  return values.length

    ? values.reduce((a, b) => a + b, 0)
      / values.length

    : 0;

}

// ---------- VWAP ----------

function VWAP(candles) {

  let totalPV = 0;
  let totalVolume = 0;

  for (const c of candles) {

    if (
      !Number.isFinite(c.volume) ||
      c.volume <= 0
    ) continue;

    const typicalPrice =

      (c.high + c.low + c.close) / 3;

    totalPV += typicalPrice * c.volume;

    totalVolume += c.volume;

  }

  return totalVolume > 0

    ? totalPV / totalVolume

    : null;

}

// ---------- BTST LIVE DATA ----------

async function getBTSTLiveData(item) {

  const candles = await getCandles(
    item.instrumentKey
  );

  if (candles.length < 30) return null;

  const last = candles.at(-1);

  const prev = candles.at(-2);

  // ---------- SIGNAL FRESHNESS ----------

  const candleEnd =

    new Date(last.time).getTime() + 300000;

  const age = Date.now() - candleEnd;

  if (
    !Number.isFinite(age) ||
    age < 0 ||
    age >= 300000
  ) return null;

  if (
    new Date(last.time).getTime() -
    new Date(prev.time).getTime() !== 300000
  ) return null;

  // ---------- DATA VALIDATION ----------

  if (
    !Number.isFinite(last.oi) ||
    !Number.isFinite(prev.oi) ||
    last.oi <= 0 ||
    prev.oi <= 0 ||
    !Number.isFinite(last.volume) ||
    !Number.isFinite(prev.volume) ||
    last.volume <= 0
  ) return null;

  const closes = candles.map(
    c => c.close
  );

  if (!closes.every(
    x => Number.isFinite(x) && x > 0
  )) return null;

  const ema9 = EMA(
    closes, CONFIG.EMA_FAST
  );

  const ema15 = EMA(
    closes, CONFIG.EMA_SLOW
  );

  const vwap = VWAP(candles);

  if (
    !Number.isFinite(ema9) ||
    !Number.isFinite(ema15) ||
    !Number.isFinite(vwap)
  ) return null;

  // ---------- VOLUME ----------

  const volumeHistory = candles

    .slice(-21, -1)

    .map(c => c.volume);

  if (
    volumeHistory.length !== 20 ||
    !volumeHistory.every(
      x => Number.isFinite(x) && x >= 0
    )
  ) return null;

  const volumeAverage =
    average(volumeHistory);

  if (volumeAverage <= 0) return null;

  const volumeRatio =

    last.volume / volumeAverage;

  const volumeChange =

    last.volume - prev.volume;

  // ---------- OI CHANGE ----------

  const oiChangeValue =

    last.oi - prev.oi;

  const oiChangePct =

    (oiChangeValue / prev.oi) * 100;

  // ---------- PRICE CHANGE ----------

  const priceChange =

    last.close - prev.close;

  const priceChangePct =

    (priceChange / prev.close) * 100;

  // ---------- DAY HIGH / LOW ----------

  const dayHigh = Math.max(

    ...candles.map(c => c.high)

  );

  const dayLow = Math.min(

    ...candles.map(c => c.low)

  );

  // ---------- LIVE DATA OUTPUT ----------

  const result = {

    symbol: item.symbol,

    instrumentKey: item.instrumentKey,

    underlyingKey: item.underlyingKey,

    price: last.close,

    previousPrice: prev.close,

    open: last.open,

    high: last.high,

    low: last.low,

    dayHigh,

    dayLow,

    ema9,

    ema15,

    vwap,

    priceChange,

    priceChangePct,

    volume: last.volume,

    previousVolume: prev.volume,

    volumeAverage,

    volumeRatio,

    volumeChange,

    volumeIncrease:

      volumeChange > 0 &&
      volumeRatio >= CONFIG.VOLUME_MULTIPLIER,

    oi: last.oi,

    previousOI: prev.oi,

    oiChangeValue,

    oiChangePct,

    oiIncrease: oiChangeValue > 0,

    bullishTrend:

      ema9 > ema15 &&
      last.close > ema9 &&
      last.close > vwap,

    bearishTrend:

      ema9 < ema15 &&
      last.close < ema9 &&
      last.close < vwap,

    bullishCandle:

      last.close > last.open,

    bearishCandle:

      last.close < last.open,

    candleTime: last.time,

    candleClosed: true,

    timeframe: '5min',

    oiSource: 'STOCK_FUTURES',

    dataSource: 'UPSTOX'

  };

  console.log(

    '[BTST LIVE DATA]',

    JSON.stringify(result)

  );

  return result;

}

// ---------- PART 4 START ----------

// ---------- NEWS CONFIGURATION ----------

const NEWS_FEED_URL =
  process.env.NEWS_FEED_URL || '';

const NEWS_FEED_TOKEN =
  process.env.NEWS_FEED_TOKEN || '';

const NEWS_MAX_AGE = 6 * 60 * 60 * 1000;

// ---------- LIVE NEWS ----------

async function getLiveNews() {

  if (!NEWS_FEED_URL) {

    console.log('[NEWS API NOT CONFIGURED]');

    return [];

  }

  try {

    const response = await fetch(
      NEWS_FEED_URL,
      {
        headers: {
          Accept: 'application/json',

          ...(NEWS_FEED_TOKEN
            ? {
                Authorization:
                  `Bearer ${NEWS_FEED_TOKEN}`
              }
            : {})
        },

        signal: AbortSignal.timeout(15000)
      }
    );

    if (!response.ok) {

      throw new Error(
        `NEWS API ERROR ${response.status}`
      );

    }

    const data = await response.json();

    const articles = Array.isArray(data)
      ? data
      : data.articles || data.data || [];

    if (!Array.isArray(articles)) {
      return [];
    }

    return articles.filter(x => {

      const time = new Date(
        x.publishedAt || x.published_at
      ).getTime();

      const age = Date.now() - time;

      return (

        Number.isFinite(time) &&

        age >= 0 &&

        age <= NEWS_MAX_AGE

      );

    });

  } catch (error) {

    console.log(
      '[NEWS ERROR]',
      error.message
    );

    return [];

  }

}

// ---------- STOCK NEWS FILTER ----------

function getStockNews(symbol, articles) {

  const stockSymbol =
    String(symbol).toUpperCase();

  const matched = articles.filter(x => {

    const symbols = Array.isArray(x.symbols)
      ? x.symbols
      : [x.symbol];

    return symbols.some(s =>

      String(s || '')
        .toUpperCase() === stockSymbol

    );

  });

  const positive = matched.filter(x =>

    String(x.sentiment || '')
      .toUpperCase() === 'POSITIVE'

  );

  const negative = matched.filter(x =>

    String(x.sentiment || '')
      .toUpperCase() === 'NEGATIVE'

  );

  let sentiment = 'NEUTRAL';

  if (
    positive.length > 0 &&
    negative.length === 0
  ) {

    sentiment = 'POSITIVE';

  } else if (
    negative.length > 0 &&
    positive.length === 0
  ) {

    sentiment = 'NEGATIVE';

  }

  return {

    sentiment,

    positiveCount: positive.length,

    negativeCount: negative.length,

    newsCount: matched.length,

    headlines: matched.slice(0, 5).map(x => ({

      title: x.title || x.headline,

      source: x.source || null,

      url: x.url || null,

      publishedAt:
        x.publishedAt || x.published_at

    }))

  };

}

// ---------- BTST SIGNAL ENGINE ----------

function analyseBTST(item, live, articles) {

  if (!live) return null;

  const news = getStockNews(
    item.symbol,
    articles
  );

  // ---------- NEWS REQUIRED ----------

  if (news.sentiment === 'NEUTRAL') {

    console.log(
      '[BTST NEWS WAIT]',
      item.symbol
    );

    return null;

  }

  // ---------- DAY RANGE ----------

  const dayRange =
    live.dayHigh - live.dayLow;

  if (
    !Number.isFinite(dayRange) ||
    dayRange <= 0
  ) return null;

  const closePosition =

    (live.price - live.dayLow) / dayRange;

  // ---------- CE BUY CONDITIONS ----------

  const bullish = {

    emaTrend: live.bullishTrend === true,

    priceIncrease: live.priceChange > 0,

    oiIncrease: live.oiIncrease === true,

    changeInOI: live.oiChangeValue > 0,

    volumeIncrease:
      live.volumeIncrease === true,

    bullishCandle:
      live.bullishCandle === true,

    nearDayHigh: closePosition >= 0.75,

    positiveNews:
      news.sentiment === 'POSITIVE'

  };

  // ---------- PE BUY CONDITIONS ----------

  const bearish = {

    emaTrend: live.bearishTrend === true,

    priceDecrease: live.priceChange < 0,

    oiIncrease: live.oiIncrease === true,

    changeInOI: live.oiChangeValue > 0,

    volumeIncrease:
      live.volumeIncrease === true,

    bearishCandle:
      live.bearishCandle === true,

    nearDayLow: closePosition <= 0.25,

    negativeNews:
      news.sentiment === 'NEGATIVE'

  };

  const buyCount = Object.values(bullish)
    .filter(Boolean).length;

  const sellCount = Object.values(bearish)
    .filter(Boolean).length;

  console.log('[BTST CONFIRMATION]', {

    symbol: item.symbol,

    buy: buyCount + '/8',

    sell: sellCount + '/8',

    news: news.sentiment,

    volumeRatio: live.volumeRatio,

    oiChange: live.oiChangePct

  });

  // ---------- ALL CONDITIONS REQUIRED ----------

  let signal = null;
  let action = null;
  let gapCandidate = null;

  if (buyCount === 8) {

    signal = 'BTST_CE_BUY';

    action = 'BUY CE';

    gapCandidate = 'GAP_UP_CANDIDATE';

  } else if (sellCount === 8) {

    signal = 'BTST_PE_BUY';

    action = 'BUY PE';

    gapCandidate = 'GAP_DOWN_CANDIDATE';

  } else {

    return null;

  }

  const result = {

    ...live,

    marketType: 'STOCK',

    strategy: 'BTST',

    signal,

    action,

    optionSide:
      buyCount === 8 ? 'CE' : 'PE',

    gapCandidate,

    confirmation: '8/8',

    conditions:
      buyCount === 8 ? bullish : bearish,

    newsSentiment: news.sentiment,

    newsCount: news.newsCount,

    headlines: news.headlines,

    closePosition,

    signalTime: new Date().toISOString(),

    tradeDate: istDate(),

    dataSource: 'UPSTOX'

  };

  console.log(

    '[BTST CANDIDATE]',

    JSON.stringify(result)

  );

  return result;

}

// ---------- PART 5 START ----------

// ---------- BTST RISK CONFIG ----------

const BTST_RISK = {

  CAPITAL: 120000,

  MAX_RISK_PERCENT: 1,

  SL_PERCENT: 20,

  MIN_DELTA: 0.50,

  MAX_DELTA: 0.80,

  MAX_SPREAD: 2,

  MIN_PREMIUM: 5

};

// ---------- AUTOMATIC STRIKE ----------

async function selectBTSTStrike(signal) {

  const side = signal.optionSide;

  if (!['CE', 'PE'].includes(side)) {
    return null;
  }

  const contracts = state.options.filter(x =>

    x.segment === 'NSE_FO' &&

    x.underlying_key ===
      signal.underlyingKey &&

    x.instrument_type === side &&

    expiryOf(x.expiry) > istDate()

  );

  if (!contracts.length) return null;

  // Avoid near-expiry physical settlement risk

  const minExpiry = istDate(
    new Date(Date.now() + 7 * 86400000)
  );

  const expiry = contracts

    .map(x => expiryOf(x.expiry))

    .filter(x => x >= minExpiry)

    .sort()[0];

  if (!expiry) return null;

  const response = await api(

    `/v2/option/chain?instrument_key=${
      encodeURIComponent(
        signal.underlyingKey
      )
    }&expiry_date=${expiry}`

  );

  const rows = response.data || [];

  if (!Array.isArray(rows)) return null;

  const choices = rows.map(row => {

    const option = side === 'CE'

      ? row.call_options

      : row.put_options;

    if (!option) return null;

    const md = option.market_data || {};

    const greeks =
      option.option_greeks || {};

    const contract = contracts.find(x =>

      x.instrument_key ===
        option.instrument_key &&

      expiryOf(x.expiry) === expiry

    );

    if (!contract) return null;

    const ltp = Number(md.ltp);

    const bid = Number(md.bid_price);

    const ask = Number(md.ask_price);

    const delta = Number(greeks.delta);

    const oi = Number(md.oi);

    const volume = Number(md.volume);

    const strike =
      Number(contract.strike_price);

    const lotSize =
      Number(contract.lot_size);

    const spot =
      Number(row.underlying_spot_price);

    if (

      ![
        ltp, bid, ask, delta,
        oi, volume, strike,
        lotSize, spot
      ].every(Number.isFinite) ||

      ltp < BTST_RISK.MIN_PREMIUM ||

      bid <= 0 ||

      ask < bid ||

      oi <= 0 ||

      volume <= 0 ||

      strike <= 0 ||

      spot <= 0 ||

      lotSize <= 0

    ) return null;

    // ---------- DELTA FILTER ----------

    const deltaPass = side === 'CE'

      ? delta >= BTST_RISK.MIN_DELTA &&
        delta <= BTST_RISK.MAX_DELTA

      : delta <= -BTST_RISK.MIN_DELTA &&
        delta >= -BTST_RISK.MAX_DELTA;

    if (!deltaPass) return null;

    // ---------- SPREAD FILTER ----------

    const spread =
      ((ask - bid) / bid) * 100;

    if (
      spread > BTST_RISK.MAX_SPREAD
    ) return null;

    // ---------- CAPITAL FILTER ----------

    const premiumCost = ask * lotSize;

    const maxRisk =
      BTST_RISK.CAPITAL *
      BTST_RISK.MAX_RISK_PERCENT / 100;

    const plannedRisk =

      premiumCost *
      BTST_RISK.SL_PERCENT / 100;

    if (

      premiumCost > BTST_RISK.CAPITAL ||

      plannedRisk > maxRisk

    ) return null;

    return {

      symbol: contract.trading_symbol,

      instrumentKey:
        contract.instrument_key,

      side,

      strike,

      expiry,

      lotSize,

      ltp,

      bid,

      ask,

      delta,

      oi,

      volume,

      spread,

      spotPrice: spot,

      premiumCost,

      plannedRisk

    };

  }).filter(Boolean);

  // ---------- BEST OPTION RANKING ----------

  const maxVolume = Math.max(

    ...choices.map(x => x.volume),

    1

  );

  const maxOI = Math.max(

    ...choices.map(x => x.oi),

    1

  );

  const score = x =>

    (x.volume / maxVolume) * 40 +

    (x.oi / maxOI) * 30 +

    (1 - Math.min(

      Math.abs(
        Math.abs(x.delta) - 0.65
      ) / 0.15,

      1

    )) * 20 +

    (1 - Math.min(

      x.spread / 2,

      1

    )) * 10;

  choices.sort(
    (a, b) => score(b) - score(a)
  );

  const selected = choices[0] || null;

  if (selected) {

    console.log(

      '[BTST OPTION SELECTED]',

      JSON.stringify(selected)

    );

  } else {

    console.log(

      '[BTST OPTION REJECT]',

      signal.symbol,

      'NO VALID LIQUID CONTRACT'

    );

  }

  return selected;

}

// ---------- ENTRY SL TARGET ----------

function calculateBTSTRisk(option) {

  if (

    !option ||

    !Number.isFinite(option.ask) ||

    option.ask <= 0 ||

    !Number.isFinite(option.lotSize) ||

    option.lotSize <= 0

  ) return null;

  const round2 = value =>

    Math.round(
      (value + Number.EPSILON) * 100
    ) / 100;

  // BUY entry uses live ASK price

  const entry = round2(option.ask);

  const stopLoss = round2(

    entry *
    (1 - BTST_RISK.SL_PERCENT / 100)

  );

  const risk = entry - stopLoss;

  if (risk <= 0) return null;

  const target1 = round2(

    entry + risk * CONFIG.TARGET1_RR

  );

  const target2 = round2(

    entry + risk * CONFIG.TARGET2_RR

  );

  const riskPerLot = round2(

    risk * option.lotSize

  );

  const premiumCost = round2(

    entry * option.lotSize

  );

  const maxRisk =

    BTST_RISK.CAPITAL *
    BTST_RISK.MAX_RISK_PERCENT / 100;

  if (

    riskPerLot > maxRisk ||

    premiumCost > BTST_RISK.CAPITAL

  ) return null;

  return {

    entry,

    stopLoss,

    target1,

    target2,

    lotSize: option.lotSize,

    quantity: option.lotSize,

    lots: 1,

    riskPerLot,

    premiumCost,

    maxPremiumLoss: premiumCost,

    overnightRisk: true,

    riskReward1: '1:1.5',

    riskReward2: '1:2.5'

  };

}

// ---------- PART 6 START ----------

// ---------- BTST SCAN CONFIG ----------

const BTST_SCAN = {

  START_MINUTE: 15 * 60 + 20,

  END_MINUTE: 15 * 60 + 28,

  MAX_SIGNALS: 1,

  CONCURRENCY: 3

};

let lastBTSTScanDate = '';

let btstScanRunning = false;

let lastMasterDate = '';

// ---------- IST MARKET TIME ----------

function getISTMarketTime() {

  const parts = new Intl.DateTimeFormat(
    'en-GB',
    {
      timeZone: 'Asia/Kolkata',
      weekday: 'short',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23'
    }
  ).formatToParts(new Date());

  const p = Object.fromEntries(

    parts.map(x => [x.type, x.value])

  );

  return {

    date: istDate(),

    weekday: [
      'Mon', 'Tue', 'Wed',
      'Thu', 'Fri'
    ].includes(p.weekday),

    totalMinutes:
      Number(p.hour) * 60 +
      Number(p.minute),

    second: Number(p.second)

  };

}

// ---------- BTST SCAN WINDOW ----------

function isBTSTScanTime() {

  const t = getISTMarketTime();

  return (

    t.weekday &&

    t.totalMinutes >=
      BTST_SCAN.START_MINUTE &&

    t.totalMinutes <
      BTST_SCAN.END_MINUTE

  );

}

// ---------- MAIN BTST SCANNER ----------

async function scanBTST() {

  if (btstScanRunning) {

    return {
      status: 'SCAN_ALREADY_RUNNING'
    };

  }

  if (!isBTSTScanTime()) {

    return {
      status: 'OUTSIDE_BTST_SCAN_TIME'
    };

  }

  const today = istDate();

  if (lastBTSTScanDate === today) {

    return {
      status: 'TODAY_SCAN_COMPLETED'
    };

  }

  btstScanRunning = true;
  state.running = true;

  const output = [];
  const candidates = [];
  const errors = [];

  let scanned = 0;

  try {

    console.log(
      '[BTST AUTO SCAN START]',
      today
    );

    // ---------- INSTRUMENT REFRESH ----------

    if (

      !state.stocks.length ||

      lastMasterDate !== today

    ) {

      await loadInstruments();

      lastMasterDate = today;

    }

    // ---------- LIVE NEWS ----------

    const articles = await getLiveNews();

    if (!articles.length) {

      console.log(
        '[BTST WAIT] NO LIVE NEWS'
      );

      return {
        status: 'NO_LIVE_NEWS'
      };

    }

    // ---------- NEWS SHORTLIST ----------

    const universe = getBTSTStocks()
      .filter(item => {

        const news = getStockNews(

          item.symbol,
          articles

        );

        return [

          'POSITIVE',
          'NEGATIVE'

        ].includes(news.sentiment);

      });

    console.log(

      '[BTST NEWS SHORTLIST]',

      universe.length

    );

    let cursor = 0;

    // ---------- LIVE DATA WORKER ----------

    async function worker() {

      while (cursor < universe.length) {

        if (!isBTSTScanTime()) break;

        const item = universe[cursor++];

        scanned++;

        try {

          console.log(

            '[BTST SCAN PROGRESS]',

            scanned + '/' +
              universe.length,

            item.symbol

          );

          const live =
            await getBTSTLiveData(item);

          if (!live) continue;

          const signal = analyseBTST(

            item,

            live,

            articles

          );

          if (!signal) continue;

          candidates.push(signal);

        } catch (error) {

          errors.push({

            symbol: item.symbol,

            message: error.message

          });

          console.log(

            '[BTST SCAN ERROR]',

            item.symbol,

            error.message

          );

        }

      }

    }

    // ---------- PARALLEL SCAN ----------

    await Promise.all(

      Array.from(

        { length: BTST_SCAN.CONCURRENCY },

        () => worker()

      )

    );

    // ---------- CANDIDATE RANKING ----------

    function candidateScore(x) {

      return (

        Math.min(x.volumeRatio, 5) * 20 +

        Math.min(x.oiChangePct, 10) * 3 +

        Math.min(
          Math.abs(x.priceChangePct), 3
        ) * 10 +

        Math.min(x.newsCount, 5) * 2

      );

    }

    candidates.sort(

      (a, b) =>
        candidateScore(b) -
        candidateScore(a)

    );

    // ---------- OPTION SELECTION ----------

    for (const candidate of candidates) {

      if (!isBTSTScanTime()) break;

      if (

        output.length >=
          BTST_SCAN.MAX_SIGNALS

      ) break;

      try {

        // Refresh before strike selection

        const item = universe.find(x =>

          x.symbol === candidate.symbol

        );

        if (!item) continue;

        const live =
          await getBTSTLiveData(item);

        const result = analyseBTST(

          item,

          live,

          articles

        );

        if (

          !result ||

          result.signal !== candidate.signal

        ) continue;

        // ---------- DUPLICATE CHECK ----------

        const key = [

          today,

          result.symbol,

          result.signal

        ].join('_');

        if (state.lastAlerts.has(key)) {

          console.log(
            '[BTST DUPLICATE BLOCKED]',
            key
          );

          continue;

        }

        // ---------- AUTOMATIC STRIKE ----------

        const option =
          await selectBTSTStrike(result);

        if (!option) continue;

        // ---------- RISK MANAGEMENT ----------

        const risk =
          calculateBTSTRisk(option);

        if (!risk) continue;

        // ---------- FINAL FRESHNESS ----------

        const age = Date.now() -

          (
            new Date(
              result.candleTime
            ).getTime() + 300000
          );

        if (

          !isBTSTScanTime() ||

          !Number.isFinite(age) ||

          age < 0 ||

          age >= 300000

        ) {

          console.log(
            '[BTST SIGNAL EXPIRED]',
            result.symbol
          );

          continue;

        }

        // ---------- FINAL LIVE SIGNAL ----------

        const alert = {

          ...result,

          title: 'SMART TRADE BTST ALERT',

          strike: option.strike,

          optionSymbol: option.symbol,

          optionInstrumentKey:
            option.instrumentKey,

          expiry: option.expiry,

          premium: option.ltp,

          bid: option.bid,

          ask: option.ask,

          delta: option.delta,

          optionOI: option.oi,

          optionVolume: option.volume,

          spread: option.spread,

          ...risk,

          status: 'SIGNAL_ONLY',

          profitBookingStatus:
            'NEXT_DAY_WATCH',

          alertTime:
            new Date().toISOString()

        };

        state.lastAlerts.set(

          key,

          Date.now()

        );

        output.push(alert);

        state.signals.unshift(alert);

        state.signals =
          state.signals.slice(0, 500);

        console.log(

          '[BTST LIVE SIGNAL]',

          JSON.stringify(alert)

        );

      } catch (error) {

        errors.push({

          symbol: candidate.symbol,

          message: error.message

        });

      }

    }

    // ---------- SCAN COMPLETE ----------

    lastBTSTScanDate = today;

    state.lastScan =
      new Date().toISOString();

    console.log(

      '[BTST SCAN COMPLETE]',

      JSON.stringify({

        shortlisted: universe.length,

        scanned,

        candidates: candidates.length,

        signals: output.length,

        errors: errors.length

      })

    );

    return {

      status: 'SUCCESS',

      version: CONFIG.VERSION,

      shortlisted: universe.length,

      scanned,

      candidates: candidates.length,

      signals: output,

      errors,

      lastScan: state.lastScan

    };

  } finally {

    state.errors = [

      ...errors,

      ...state.errors

    ].slice(0, 100);

    btstScanRunning = false;

    state.running = false;

  }

}

// ---------- AUTOMATIC 3:20 PM SCANNER ----------

function startBTSTAutoScanner() {

  setInterval(() => {

    if (!TOKEN) return;

    if (!isBTSTScanTime()) return;

    if (btstScanRunning) return;

    if (

      lastBTSTScanDate === istDate()

    ) return;

    scanBTST().catch(error => {

      console.error(

        '[BTST AUTO SCAN ERROR]',

        error.message

      );

    });

  }, 15000);

  console.log(
    '[BTST AUTO SCANNER STARTED]'
  );

  console.log(
    '[SCAN TIME] 03:20 PM IST'
  );

  console.log(
    '[NSE F&O STOCKS ONLY]'
  );

  console.log(
    '[MANUAL TRADE ONLY]'
  );

}

// ---------- PART 7 START ----------

const fs = require('fs');
const crypto = require('crypto');

const HISTORY_FILE =
  process.env.HISTORY_FILE ||
  './btst-history.json';

const SCANNER_API_KEY =
  process.env.SCANNER_API_KEY || '';

const DASHBOARD_ORIGIN =
  process.env.DASHBOARD_ORIGIN || '';

state.exitAlerts = [];

let profitMonitorRunning = false;

// ---------- SAVE SIGNAL HISTORY ----------

function saveBTSTHistory() {

  try {

    const data = {

      signals: state.signals,

      exitAlerts: state.exitAlerts,

      lastBTSTScanDate,

      lastScan: state.lastScan

    };

    fs.writeFileSync(
      HISTORY_FILE + '.tmp',
      JSON.stringify(data, null, 2)
    );

    fs.renameSync(
      HISTORY_FILE + '.tmp',
      HISTORY_FILE
    );

  } catch (error) {

    console.error(
      '[HISTORY SAVE ERROR]',
      error.message
    );

  }

}

// ---------- LOAD SIGNAL HISTORY ----------

function loadBTSTHistory() {

  try {

    if (!fs.existsSync(HISTORY_FILE)) {
      return;
    }

    const data = JSON.parse(

      fs.readFileSync(
        HISTORY_FILE,
        'utf8'
      )

    );

    state.signals =
      data.signals || [];

    state.exitAlerts =
      data.exitAlerts || [];

    lastBTSTScanDate =
      data.lastBTSTScanDate || '';

    state.lastScan =
      data.lastScan || null;

    for (const signal of state.signals) {

      const key = [

        signal.tradeDate,

        signal.symbol,

        signal.signal

      ].join('_');

      state.lastAlerts.set(
        key,
        Date.now()
      );

    }

    console.log(
      '[BTST HISTORY LOADED]',
      state.signals.length
    );

  } catch (error) {

    console.error(
      '[HISTORY LOAD ERROR]',
      error.message
    );

  }

}

// ---------- LIVE OPTION QUOTE ----------

async function getBTSTOptionQuote(key) {

  const response = await api(

    `/v2/market-quote/quotes?instrument_key=${
      encodeURIComponent(key)
    }`

  );

  const quote = Object.values(
    response.data || {}
  ).find(q =>
    q.instrument_token === key
  );

  if (!quote) return null;

  const ltp = Number(
    quote.last_price
  );

  const bid = Number(
    quote.depth?.buy?.[0]?.price
  );

  const tradeTime = new Date(
    quote.last_trade_time
  ).getTime();

  const age = Date.now() - tradeTime;

  if (

    !Number.isFinite(ltp) ||

    !Number.isFinite(bid) ||

    ltp <= 0 ||

    bid <= 0 ||

    !Number.isFinite(age) ||

    age < 0 ||

    age > 60000

  ) return null;

  return {

    ltp,

    bid,

    tradeTime:
      new Date(tradeTime).toISOString()

  };

}

// ---------- PROFIT BOOKING MONITOR ----------

async function monitorBTSTProfit() {

  const t = getISTMarketTime();

  if (

    !TOKEN ||

    !t.weekday ||

    t.totalMinutes < 555 ||

    t.totalMinutes >= 930 ||

    profitMonitorRunning

  ) return;

  profitMonitorRunning = true;

  try {

    const pending = state.signals.filter(x =>

      x.tradeDate < t.date &&

      x.profitBookingStatus ===
        'NEXT_DAY_WATCH'

    );

    for (const signal of pending) {

      try {

        if (signal.expiry < t.date) {

          signal.profitBookingStatus =
            'EXPIRED_REVIEW_REQUIRED';

          saveBTSTHistory();

          continue;

        }

        const quote =
          await getBTSTOptionQuote(
            signal.optionInstrumentKey
          );

        if (!quote) continue;

        // Exit estimate uses live BID price

        const exitPrice = quote.bid;

        const profitPoints =
          exitPrice - signal.entry;

        const profitPercent =

          (profitPoints / signal.entry)
          * 100;

        const profitAmount =

          profitPoints * signal.quantity;

        const round2 = x =>
          Math.round(x * 100) / 100;

        let reason = null;

        // ---------- TARGET 2 ----------

        if (exitPrice >= signal.target2) {

          reason = 'TARGET_2_HIT';

        }

        // ---------- TARGET 1 ----------

        else if (
          exitPrice >= signal.target1
        ) {

          reason = 'TARGET_1_HIT';

        }

        // ---------- STOP LOSS ----------

        else if (
          exitPrice <= signal.stopLoss
        ) {

          reason = 'STOP_LOSS_HIT';

        }

        // ---------- 9:25 AM TIME EXIT ----------

        else if (t.totalMinutes >= 565) {

          reason = 'TIME_EXIT_REVIEW';

        }

        signal.livePremium = quote.ltp;

        signal.liveBid = quote.bid;

        signal.liveProfit =
          round2(profitAmount);

        signal.liveProfitPercent =
          round2(profitPercent);

        if (!reason) continue;

        const alert = {

          title:
            'BTST PROFIT BOOKING ALERT',

          symbol: signal.symbol,

          optionSymbol:
            signal.optionSymbol,

          optionInstrumentKey:
            signal.optionInstrumentKey,

          strike: signal.strike,

          optionSide: signal.optionSide,

          action: 'SELL_TO_CLOSE_REVIEW',

          reason,

          entry: signal.entry,

          exitPrice,

          profitPoints:
            round2(profitPoints),

          profitPercent:
            round2(profitPercent),

          estimatedPnL:
            round2(profitAmount),

          quantity: signal.quantity,

          tradeDate: signal.tradeDate,

          exitDate: t.date,

          alertTime:
            new Date().toISOString(),

          orderExecuted: false,

          dataSource: 'UPSTOX'

        };

        signal.profitBookingStatus =
          reason;

        signal.exitAlert = alert;

        state.exitAlerts.unshift(alert);

        state.exitAlerts =
          state.exitAlerts.slice(0, 500);

        saveBTSTHistory();

        console.log(

          '[BTST PROFIT BOOKING ALERT]',

          JSON.stringify(alert)

        );

      } catch (error) {

        console.error(

          '[BTST EXIT ERROR]',

          signal.symbol,

          error.message

        );

      }

    }

  } finally {

    profitMonitorRunning = false;

  }

}

// ---------- AUTO PROFIT MONITOR ----------

function startProfitMonitor() {

  setInterval(() => {

    monitorBTSTProfit().catch(error => {

      console.error(

        '[PROFIT MONITOR ERROR]',

        error.message

      );

    });

  }, 15000);

  console.log(
    '[NEXT DAY PROFIT MONITOR STARTED]'
  );

}

// ---------- API SECURITY ----------

function isAuthorized(req) {

  const provided =
    req.headers['x-api-key'];

  if (

    !SCANNER_API_KEY ||

    typeof provided !== 'string'

  ) return false;

  const expected =
    Buffer.from(SCANNER_API_KEY);

  const received =
    Buffer.from(provided);

  return (

    expected.length === received.length &&

    crypto.timingSafeEqual(
      expected,
      received
    )

  );

}

// ---------- HTTP SERVER ----------

const server = http.createServer(

  async (req, res) => {

    function send(status, data) {

      res.writeHead(status, {

        'Content-Type':
          'application/json',

        'Cache-Control': 'no-store'

      });

      res.end(JSON.stringify(data));

    }

    const origin = req.headers.origin;

    res.setHeader('Vary', 'Origin');

    if (origin) {

      if (origin !== DASHBOARD_ORIGIN) {

        return send(403, {

          error: 'CORS BLOCKED'

        });

      }

      res.setHeader(

        'Access-Control-Allow-Origin',

        DASHBOARD_ORIGIN

      );

    }

    res.setHeader(

      'Access-Control-Allow-Methods',

      'GET, OPTIONS'

    );

    res.setHeader(

      'Access-Control-Allow-Headers',

      'Content-Type, X-API-Key'

    );

    if (req.method === 'OPTIONS') {

      res.writeHead(204);

      return res.end();

    }

    if (req.method !== 'GET') {

      return send(405, {

        error: 'METHOD NOT ALLOWED'

      });

    }

    const url = new URL(

      req.url,

      'http://localhost'

    );

    try {

      // ---------- API AUTH ----------

      if (
        url.pathname.startsWith('/api/')
      ) {

        if (!isAuthorized(req)) {

          return send(401, {

            error: 'UNAUTHORIZED'

          });

        }

      }

      // ---------- HOME ----------

      if (url.pathname === '/') {

        return send(200, {

          status: 'ONLINE',

          version: CONFIG.VERSION,

          strategy: 'NEWS BASED BTST',

          dataSource: 'UPSTOX',

          scanTime: '15:20 IST',

          market: 'NSE F&O STOCKS ONLY',

          autoOrder: false,

          endpoints: [

            '/health',

            '/api/market/status',

            '/api/market/instruments',

            '/api/market/scan',

            '/api/market/signals',

            '/api/market/alerts',

            '/api/market/profit-booking'

          ]

        });

      }

      // ---------- HEALTH ----------

      if (url.pathname === '/health') {

        return send(200, {

          status: 'OK',

          version: CONFIG.VERSION,

          tokenConfigured: Boolean(TOKEN),

          newsConfigured:
            Boolean(NEWS_FEED_URL),

          apiKeyConfigured:
            Boolean(SCANNER_API_KEY),

          stocks: state.stocks.length,

          indexes: 0,

          options: state.options.length,

          running: state.running,

          lastScan: state.lastScan

        });

      }

      // ---------- INSTRUMENTS ----------

      if (

        url.pathname ===
        '/api/market/instruments'

      ) {

        return send(200, {

          stocks: state.stocks.length,

          indexes: 0,

          options: state.options.length,

          instruments: getBTSTStocks()

        });

      }

      // ---------- SCANNER STATUS ----------

      if (

        url.pathname ===
        '/api/market/status'

      ) {

        return send(200, {

          status: 'SUCCESS',

          version: CONFIG.VERSION,

          running: state.running,

          stocks: state.stocks.length,

          indexes: 0,

          options: state.options.length,

          signals: state.signals.length,

          exitAlerts:
            state.exitAlerts.length,

          lastScan: state.lastScan,

          scanTime: '15:20 IST',

          errors: state.errors.slice(0, 30)

        });

      }

      // ---------- MANUAL SCAN ----------

      if (

        url.pathname ===
        '/api/market/scan'

      ) {

        const result = await scanBTST();

        saveBTSTHistory();

        return send(200, result);

      }

      // ---------- BTST SIGNALS ----------

      if (

        url.pathname ===
        '/api/market/signals'

      ) {

        return send(200, {

          status: 'SUCCESS',

          count: state.signals.length,

          signals: state.signals

        });

      }

      // ---------- LIVE ALERTS ----------

      if (

        url.pathname ===
        '/api/market/alerts'

      ) {

        return send(200, {

          status: 'SUCCESS',

          count: state.signals.length,

          alerts: state.signals

        });

      }

      // ---------- PROFIT BOOKING ----------

      if (

        url.pathname ===
        '/api/market/profit-booking'

      ) {

        return send(200, {

          status: 'SUCCESS',

          count: state.exitAlerts.length,

          alerts: state.exitAlerts

        });

      }

      return send(404, {

        error: 'ROUTE NOT FOUND'

      });

    } catch (error) {

      return send(500, {

        error: error.message

      });

    }

  }

);

// ---------- SERVER START ----------

async function start() {

  loadBTSTHistory();

  server.listen(
    CONFIG.PORT,
    '0.0.0.0',

    async () => {

      console.log(
        'SMART TRADE BTST PRO STARTED'
      );

      console.log('PORT:', CONFIG.PORT);

      console.log('NSE F&O STOCKS ONLY');
      console.log('AUTOMATIC 3:20 PM SCAN');
      console.log('NEWS CONFIRMATION REQUIRED');
      console.log('BTST CE BUY / PE BUY');
      console.log('AUTOMATIC STRIKE SELECTION');
      console.log('NEXT DAY PROFIT BOOKING');
      console.log('MANUAL TRADE ONLY');

      try {

        if (!TOKEN) {
          throw new Error(
            'UPSTOX_ACCESS_TOKEN MISSING'
          );
        }

        console.log(
          '[BACKGROUND INSTRUMENT LOADING]'
        );

        await loadInstruments();

        if (!state.stocks.length ||
            !state.options.length) {
          throw new Error(
            'INSTRUMENT DATA EMPTY'
          );
        }

        lastMasterDate = istDate();

        console.log(
          '[INSTRUMENT LOADING SUCCESS]'
        );

        console.log(
          '[RAM USAGE MB]',
          Math.round(
            process.memoryUsage().rss / 1048576
          )
        );

        startBTSTAutoScanner();

        startProfitMonitor();

        setInterval(
          saveBTSTHistory,
          15000
        );

      } catch (error) {

        console.error(
          '[STARTUP ERROR]',
          error.message
        );

      }

    }

  );

}

start();

