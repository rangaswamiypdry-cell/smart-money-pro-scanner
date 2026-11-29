
'use strict';

const http = require('http');

const CONFIG = {
  VERSION: 'SMART_TRADE_INDIA_V12',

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

    nextApiTime = Date.now() + 200;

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

      const delay = retryAfter === null
        ? 2000 * (attempt + 1)
        : Number.isFinite(seconds)
          ? seconds * 1000
          : Date.parse(retryAfter) - Date.now();

      const wait = Math.max(
        2000,
        Number.isFinite(delay) ? delay : 2000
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

// ---------- INSTRUMENT MASTER ----------

async function loadInstruments() {

  const response = await fetch(MASTER_URL, {
    signal: AbortSignal.timeout(60000)
  });

  if (!response.ok) {
    throw new Error(
      'Instrument master download failed'
    );
  }

  const zlib = require('zlib');

  const buffer = Buffer.from(
    await response.arrayBuffer()
  );

  const records = JSON.parse(
    zlib.gunzipSync(buffer).toString('utf8')
  );

  state.instruments = records;

  console.log(
    '[MASTER INSTRUMENTS]',
    records.length
  );

  // ---------- NSE F&O STOCKS ----------

  const futures = records.filter(x =>

    x.segment === 'NSE_FO' &&

    x.instrument_type === 'FUT' &&

    x.underlying_type === 'EQUITY' &&

    x.underlying_symbol &&

    x.instrument_key &&

    x.underlying_key &&

    x.expiry &&

    expiryOf(x.expiry) >= istDate()

  );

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

  console.log(
    '[NSE F&O STOCKS]',
    state.stocks.length
  );

  // ---------- INDEX SELECTION ----------

  const normalizeIndexName = value =>

    String(value || '')
      .toUpperCase()
      .replace(/[^A-Z0-9]/g, '');

  const wantedIndexes = new Set([

    'NIFTY',
    'NIFTY50',

    'NIFTYBANK',
    'BANKNIFTY',

    'NIFTYFINSERVICE',
    'FINNIFTY',
    'NIFTYFINANCIALSERVICES',

    'SENSEX'

  ]);

  state.indexes = records.filter(x => {

    const segment =
      String(x.segment || '');

    const name = normalizeIndexName(

      x.trading_symbol ||
      x.name ||
      x.underlying_symbol ||
      ''

    );

    return (

      segment.endsWith('_INDEX') &&

      wantedIndexes.has(name) &&

      Boolean(x.instrument_key)

    );

  });

  console.log(
    '[V12 SELECTED INDEXES]',

    state.indexes.map(x => ({

      name: x.trading_symbol,

      segment: x.segment,

      key: x.instrument_key

    }))
  );

  // ---------- OPTION CONTRACTS ----------

  state.options = records.filter(x =>

    ['NSE_FO', 'BSE_FO']
      .includes(x.segment) &&

    ['CE', 'PE']
      .includes(x.instrument_type) &&

    x.underlying_key &&

    x.instrument_key &&

    x.expiry

  );

  console.log(
    '[OPTION CONTRACTS]',
    state.options.length
  );

  return {

    stockFutures: state.stocks.length,

    indexes: state.indexes.map(x => ({

      symbol: x.trading_symbol,

      key: x.instrument_key

    })),

    options: state.options.length

  };
}

// ---------- INDEX FUTURE KEY ----------

function getIndexFutureKey(item) {

  const futures = state.instruments.filter(x =>

    ['NSE_FO', 'BSE_FO']
      .includes(x.segment) &&

    x.instrument_type === 'FUT' &&

    x.underlying_key === item.underlyingKey &&

    x.instrument_key &&

    expiryOf(x.expiry) >= istDate()

  );

  futures.sort((a, b) =>

    expiryOf(a.expiry).localeCompare(
      expiryOf(b.expiry)
    )

  );

  return futures[0]?.instrument_key || null;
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

// ---------- 5 MINUTE CANDLES ----------

async function getCandles(instrumentKey) {

  const key = encodeURIComponent(
    instrumentKey
  );

  const from = istDate(
    new Date(Date.now() - 25 * 86400000)
  );

  const yesterday = istDate(
    new Date(Date.now() - 86400000)
  );

  const [history, intraday] =
    await Promise.all([

      api(
        `/v3/historical-candle/${key}/minutes/5/${yesterday}/${from}`
      ),

      api(
        `/v3/historical-candle/intraday/${key}/minutes/5`
      )

    ]);

  return normalizeCandles([

    ...(history.data?.candles || []),

    ...(intraday.data?.candles || [])

  ]).slice(-250);
}

// ---------- STOCK DAILY CANDLES ----------

const dailyCandleCache = new Map();

async function getDailyCandles(instrumentKey) {

  const today = istDate();

  const cached =
    dailyCandleCache.get(instrumentKey);

  if (cached && cached.date === today) {

    return cached.candles;

  }

  const key = encodeURIComponent(
    instrumentKey
  );

  const from = istDate(
    new Date(Date.now() - 150 * 86400000)
  );

  const yesterday = istDate(
    new Date(Date.now() - 86400000)
  );

  const response = await api(

    `/v3/historical-candle/${key}/days/1/${yesterday}/${from}`

  );

  const candles =
    (response.data?.candles || [])

      .map(c => ({

        time: c[0],

        close: Number(c[4])

      }))

      .filter(c =>

        Number.isFinite(c.close) &&

        c.close > 0 &&

        istDate(new Date(c.time)) < today

      )

      .sort((a, b) =>

        new Date(a.time) -
        new Date(b.time)

      );

  if (candles.length >= 30) {

    dailyCandleCache.set(instrumentKey, {

      date: today,

      candles

    });

  }

  return candles;
}

// ---------- INDEX SPOT + FUTURES ----------

async function getIndexCandles(item) {

  const futureKey =
    getIndexFutureKey(item);

  if (!futureKey) {

    throw new Error(
      'INDEX FUTURE NOT AVAILABLE'
    );

  }

  const [spotCandles, futureCandles] =
    await Promise.all([

      getCandles(item.instrumentKey),

      getCandles(futureKey)

    ]);

  const futureMap = new Map(

    futureCandles.map(c => [

      new Date(c.time).getTime(),

      c

    ])

  );

  const lastSpot = spotCandles.at(-1);

  const lastFuture = futureCandles.at(-1);

  console.log(

    '[INDEX DATA CHECK]',

    JSON.stringify({

      symbol: item.symbol,

      futureKey,

      spotCount: spotCandles.length,

      futureCount: futureCandles.length,

      spotTime: lastSpot?.time,

      futureTime: lastFuture?.time,

      volume: lastFuture?.volume,

      oi: lastFuture?.oi,

      matched: lastSpot

        ? futureMap.has(
            new Date(lastSpot.time).getTime()
          )

        : false

    })

  );

  return spotCandles.map(c => {

    const time =
      new Date(c.time).getTime();

    const future =
      futureMap.get(time);

    const validOI =

      future &&

      Number.isFinite(future.oi) &&

      future.oi > 0;

    const validVolume =

      future &&

      Number.isFinite(future.volume) &&

      future.volume >= 0;

    if (c === lastSpot) {

      console.log('[INDEX OI CHECK]', {

        symbol: item.symbol,

        futureKey,

        candleTime: c.time,

        matched: Boolean(future),

        oi: validOI
          ? future.oi : null,

        volume: validVolume
          ? future.volume : null,

        oiAvailable: Boolean(validOI)

      });

    }

    return {

      ...c,

      volume: validVolume
        ? future.volume : null,

      oi: validOI
        ? future.oi : null

    };

  });
}


// ---------- PART 4 START ----------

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

// ---------- ATR ----------

function ATR(candles, period = 14) {

  const ranges = [];

  for (let i = 1; i < candles.length; i++) {

    const c = candles[i];

    const p = candles[i - 1];

    ranges.push(Math.max(

      c.high - c.low,

      Math.abs(c.high - p.close),

      Math.abs(c.low - p.close)

    ));

  }

  return ranges.length >= period

    ? average(ranges.slice(-period))

    : null;
}

// ---------- EXACT EMA 9/15 CROSS ----------

function detectEMACross(closes) {

  if (closes.length < 30) {

    return 'NONE';

  }

  const previousCloses =
    closes.slice(0, -1);

  const currentFast =
    EMA(closes, CONFIG.EMA_FAST);

  const currentSlow =
    EMA(closes, CONFIG.EMA_SLOW);

  const previousFast =
    EMA(previousCloses, CONFIG.EMA_FAST);

  const previousSlow =
    EMA(previousCloses, CONFIG.EMA_SLOW);

  if (

    previousFast <= previousSlow &&

    currentFast > currentSlow

  ) {

    return 'UP';

  }

  if (

    previousFast >= previousSlow &&

    currentFast < currentSlow

  ) {

    return 'DOWN';

  }

  return 'NONE';
}

// ---------- SIGNAL ENGINE ----------


function analyseInstrument(
  item,
  candles,
  dailyCandles = [],
  spotCandles = []
) {
  

  if (!candles || candles.length < 30) {

    return null;

  }

  const isStock =
    item.marketType === 'STOCK';

  const isIndex =
    item.marketType === 'INDEX';

  const closes =
    candles.map(c => c.close);

  if (!closes.every(Number.isFinite)) {

    return null;

  }

  const last = candles.at(-1);

  const prev = candles.at(-2);

  // ---------- TODAY CANDLES ONLY ----------

  if (

    istDate(new Date(last.time)) !== istDate() ||

    istDate(new Date(prev.time)) !== istDate()

  ) {

    return null;

  }

  const candleEnd =
    new Date(last.time).getTime() + 300000;

  const candleAge =
    Date.now() - candleEnd;

  if (

    candleAge < 0 ||

    candleAge >= 300000

  ) {

    return null;

  }

  if (

    new Date(last.time).getTime() -
    new Date(prev.time).getTime() !== 300000

  ) {

    return null;

  }

  // ---------- STOCK DAILY EMA ----------

  if (isStock) {

    if (dailyCandles.length < 30) {

      return null;

    }

    const previousSession = candles

      .filter(c =>

        istDate(new Date(c.time)) < istDate()

      ).at(-1);

    if (

      !previousSession ||

      istDate(new Date(dailyCandles.at(-1).time)) !==

      istDate(new Date(previousSession.time))

    ) {

      return null;

    }

  }

  // ---------- INDEX 5 MIN / STOCK DAILY ----------

  

let emaCloses = closes;

if (isStock) {

  const spotLast = spotCandles.at(-1);

  if (
    !spotLast ||
    !Number.isFinite(spotLast.close) ||
    spotLast.close <= 0 ||
    new Date(spotLast.time).getTime() !==
    new Date(last.time).getTime()
  ) {
    return null;
  }

  emaCloses = [
    ...dailyCandles.map(c => c.close),
    spotLast.close
  ];
}
  
  

  const ema9 =
    EMA(emaCloses, CONFIG.EMA_FAST);

  const ema15 =
    EMA(emaCloses, CONFIG.EMA_SLOW);

  if (

    !Number.isFinite(ema9) ||

    !Number.isFinite(ema15)

  ) {

    return null;

  }

  const cross =
    detectEMACross(emaCloses);

  // ---------- ATR ----------

  const atr =
    ATR(candles, CONFIG.ATR_PERIOD);

  if (

    !Number.isFinite(atr) ||

    atr <= 0

  ) {

    return null;

  }

  // ---------- VOLUME CONFIRMATION ----------

  const volumeHistory = candles

    .slice(-(CONFIG.VOLUME_PERIOD + 1), -1)

    .map(c => c.volume);

  if (

    volumeHistory.length !== CONFIG.VOLUME_PERIOD ||

    !volumeHistory.every(
      x => Number.isFinite(x) && x >= 0
    ) ||

    !Number.isFinite(last.volume) ||

    !Number.isFinite(prev.volume) ||

    last.volume <= 0

  ) {

    return null;

  }

  const volumeAverage =
    average(volumeHistory);

  if (volumeAverage <= 0) {

    return null;

  }

  const volumeRatio =
    last.volume / volumeAverage;

  const volumeChange =
    last.volume - prev.volume;

  const volumeChangePct =
    prev.volume > 0

      ? (volumeChange / prev.volume) * 100

      : null;

  const volumeIncrease =

    last.volume > prev.volume &&

    volumeRatio >= CONFIG.VOLUME_MULTIPLIER;

  // ---------- REAL OI CONFIRMATION ----------

  if (

    !Number.isFinite(last.oi) ||

    !Number.isFinite(prev.oi) ||

    last.oi <= 0 ||

    prev.oi <= 0

  ) {

    return null;

  }

  const oiChangeValue =
    last.oi - prev.oi;

  const oiChange =
    (oiChangeValue / prev.oi) * 100;

  const oiIncrease =

    last.oi > prev.oi &&

    oiChangeValue > 0 &&

    oiChange > 0;

  // ---------- PRICE CONFIRMATION ----------

  const priceChange =
    last.close - prev.close;

  const priceChangePct =
    prev.close > 0

      ? (priceChange / prev.close) * 100

      : null;

  
// ---------- INDEX TREND FILTER ----------

const bullishTrend =
  ema9 > ema15 &&
  last.close > ema9 &&
  last.close > ema15;

const bearishTrend =
  ema9 < ema15 &&
  last.close < ema9 &&
  last.close < ema15;

// ---------- BULLISH CONDITIONS ----------

const buy = {

  emaCross:
  isIndex
    ? cross === 'UP' && bullishTrend
    : cross === 'UP' && ema9 > ema15,

  priceIncrease:
    priceChange > 0,

  volumeIncrease:
    volumeIncrease,

  oiIncrease:
    oiIncrease,

  bullishCandle:
    last.close > last.open

};

// ---------- BEARISH CONDITIONS ----------

const sell = {

  emaCross:
  isIndex
    ? cross === 'DOWN' && bearishTrend
    : cross === 'DOWN' && ema9 < ema15,

  priceDecrease:
    priceChange < 0,

  volumeIncrease:
    volumeIncrease,

  oiIncrease:
    oiIncrease,

  bearishCandle:
    last.close < last.open

};
  

  const buyCount =
    Object.values(buy)
      .filter(Boolean).length;

  const sellCount =
    Object.values(sell)
      .filter(Boolean).length;

  // ---------- INDEX DEBUG ----------

  if (isIndex) {

    console.log(

      '[INDEX CONFIRMATION]',

      JSON.stringify({

        symbol: item.symbol,

        ema9,
        ema15,
        cross,

        price: last.close,

        previousPrice: prev.close,

        priceChange,
        priceChangePct,

        volume: last.volume,

        previousVolume: prev.volume,

        volumeChange,
        volumeChangePct,
        volumeRatio,
        volumeIncrease,

        oi: last.oi,

        previousOI: prev.oi,

        oiChange,
        oiChangeValue,
        oiIncrease,

        buyConditions: buy,

        sellConditions: sell,

        buyCount,
        sellCount,

        candleTime: last.time

      })

    );

  }

  // ---------- ALL CONDITIONS REQUIRED ----------

  let signal = 'WAIT';

if (
  isIndex
    ? buyCount === 5 && bullishTrend
    : buyCount === CONFIG.MIN_CONDITIONS
) {
  signal = 'VERY_STRONG_BUY';

} else if (
  isIndex
    ? sellCount === 5 && bearishTrend
    : sellCount === CONFIG.MIN_CONDITIONS
) {
  signal = 'VERY_STRONG_SELL';
          }

  if (signal === 'WAIT') {

    if (isIndex) {

      console.log(

        '[INDEX CONFIRMATION WAIT]',

        item.symbol,

        'EMA:', cross,

        'BUY:', buyCount + '/5',

        'SELL:', sellCount + '/5'

      );

    }

    return null;

  }

  // ---------- DIRECTION ----------

  const isBuy =
    signal === 'VERY_STRONG_BUY';

 const action = isIndex
  ? (isBuy ? 'SELL PE' : 'SELL CE')
  : (isBuy ? 'BUY CE' : 'BUY PE');

  // ---------- ENTRY / SL / TARGET ----------

  const risk =
    atr * CONFIG.SL_ATR;

  const entry =
    last.close;

  return {

    symbol: item.symbol,

    marketType: item.marketType,

    instrumentKey: item.instrumentKey,

    underlyingKey: item.underlyingKey,

    signal,

    action,

    confirmation: '5/5',

    cross,

    conditions: isBuy ? buy : sell,

    entry,

    stopLoss: isBuy

      ? entry - risk

      : entry + risk,

    target1: isBuy

      ? entry + risk * CONFIG.TARGET1_RR

      : entry - risk * CONFIG.TARGET1_RR,

    target2: isBuy

      ? entry + risk * CONFIG.TARGET2_RR

      : entry - risk * CONFIG.TARGET2_RR,

    ema9,
    ema15,

    priceChange,
    priceChangePct,

    volume: last.volume,

    previousVolume: prev.volume,

    volumeAverage,

    volumeRatio,

    volumeChange,

    volumeChangePct,

    oi: last.oi,

    previousOI: prev.oi,

    oiChange,

    oiChangeValue,

    oiSource: isIndex

      ? 'INDEX_FUTURES'

      : 'STOCK_FUTURES',

    volumeSource: isIndex

      ? 'INDEX_FUTURES'

      : 'STOCK_FUTURES',

    candleTime: last.time,

    timeframe: isStock ? '1D' : '5min',

    confirmationTimeframe: '5min',

    dataSource: 'UPSTOX',

    candleClosed: true

  };
}



            vwapEnabled: false,

            autoScanner: true,

            dataSource: 'UPSTOX'

          }

        });

      }

      return send(404, {

        error: 'Route not found'

      });

    } catch (error) {

      console.error(

        '[SERVER ERROR]',

        error.message

      );

      return send(500, {

        error: error.message

      });

    }

  }

);

// ---------- AUTO 5 MINUTE SCANNER ----------

const lastScanSlots = {
  INDEX: '',
  STOCK: ''
};

function startAutoScanner() {

  setInterval(() => {

    const now = new Date();

    const parts = new Intl.DateTimeFormat(
      'en-GB', {
        timeZone: 'Asia/Kolkata',
        weekday: 'short',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hourCycle: 'h23'
      }
    ).formatToParts(now);

    const p = Object.fromEntries(
      parts.map(x => [x.type, x.value])
    );

    const weekday = [
      'Mon', 'Tue', 'Wed', 'Thu', 'Fri'
    ].includes(p.weekday);

    const hour = Number(p.hour);
    const minute = Number(p.minute);
    const second = Number(p.second);

    const totalMinutes = hour * 60 + minute;

    if (
      !TOKEN ||
      !weekday ||
      totalMinutes < 560 ||
      totalMinutes > 930 ||
      second < 10
    ) return;

    const slot =
      `${istDate(now)}_${hour}_${Math.floor(minute / 5) * 5}`;

    for (const mode of ['INDEX', 'STOCK']) {

      const locks = state.scanLocks || {};

      if (
        locks.ALL ||
        locks[mode] ||
        lastScanSlots[mode] === slot
      ) continue;

      lastScanSlots[mode] = slot;

      console.log(
        '[AUTO SCAN START]', mode, slot
      );

      scanAll(mode).then(result => {

        console.log(
          '[AUTO SCAN RESULT]',
          JSON.stringify({
            mode,
            status: result.status,
            scanned: result.scanned,
            buy: result.buy?.length || 0,
            sell: result.sell?.length || 0,
            alerts: result.alerts?.length || 0
          })
        );

      }).catch(error => {

        console.error(
          '[AUTO SCAN ERROR]',
          mode,
          error.message
        );

      });

    }

  }, 10000);

  console.log(
    'SEPARATE INDEX AND STOCK SCANNER STARTED'
  );

  }
// ---------- SERVER START ----------

async function start() {

  try {

    if (TOKEN) {

      const instruments =
        await loadInstruments();

      console.log(

        'INSTRUMENTS:',

        instruments

      );

    } else {

      console.error(

        'UPSTOX_ACCESS_TOKEN missing'

      );

    }

  } catch (error) {

    console.error(

      'STARTUP ERROR:',

      error.message

    );

  }

  server.listen(

    CONFIG.PORT,

    '0.0.0.0',

    () => {

      console.log(

        CONFIG.VERSION,

        'STARTED'

      );

      console.log(

        'PORT:', CONFIG.PORT

      );

      console.log(

        'EMA 9/15 EXACT CROSS ONLY'

      );

      console.log(

        'INDEX 5 MINUTE EMA'

      );

      console.log(

        'STOCK DAILY EMA'

      );

      console.log(

        'OI INCREASE REQUIRED'

      );

      console.log(

        'POSITIVE CHANGE IN OI REQUIRED'

      );

      console.log(

        'VOLUME INCREASE 1.5X'

      );

      console.log(

        'PRICE INCREASE / DECREASE'

      );

      console.log(

        'ALL 5 CONDITIONS REQUIRED'

      );

      console.log(

        'MARKET UP = PE SELL'

      );

      console.log(

        'MARKET DOWN = CE SELL'

      );

      console.log(

        'INDEX OTM STRIKE ONLY'

      );

      console.log(

        'INDEX DELTA 0.30 TO 0.40'

      );

      console.log('RSI DISABLED');

      console.log('VWAP DISABLED');

      console.log(

        'NIFTY BANKNIFTY FINNIFTY SENSEX'

      );

      console.log(

        'ALL NSE F&O STOCKS'

      );

      console.log(

        'LIVE UPSTOX DATA ONLY'

      );

      console.log(

        'LIVE ALERTS ENABLED'

      );

      startAutoScanner();

    }

  );

}

start();
