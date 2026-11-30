 'use strict';

const http = require('http');
const fs = require('fs');
const zlib = require('zlib');
const { Readable } = require('stream');

const CONFIG = {
  VERSION: 'SMART_TRADE_BTST_PRO_V3_WS',

  PORT: process.env.PORT || 10000,

  TIMEFRAME: 5,

  EMA_FAST: 9,
  EMA_SLOW: 15,

  VOLUME_PERIOD: 20,
  VOLUME_MULTIPLIER: 1.5,

  MIN_CONDITIONS: 5,
  CONCURRENCY: 1,

  SCAN_HOUR: 15,
  SCAN_MINUTE: 20,

  CAPITAL: 120000,
  MAX_RISK: 1200,

  STOP_LOSS_PERCENT: 20,
  TARGET1_PERCENT: 30,
  TARGET2_PERCENT: 50,

  MIN_DELTA: 0.30,
  MAX_DELTA: 0.40,
  MAX_SPREAD: 2,

  NEWS_REQUIRED: true,
  NEWS_CACHE_HOURS: 24,

  WS_RECONNECT_MS: 5000,
  WS_MAX_RECONNECT_MS: 120000,

  AUTO_ORDER: false,
  RAM_WARNING_MB: 350
};

const TOKEN =
  process.env.UPSTOX_ACCESS_TOKEN || '';

const SCANNER_API_KEY =
  process.env.SCANNER_API_KEY || '';

const NEWS_FEED_URL =
  process.env.NEWS_FEED_URL || '';

const NEWS_WS_URL =
  process.env.NEWS_WS_URL || '';

const NEWS_API_KEY =
  process.env.NEWS_API_KEY || '';

const DASHBOARD_ORIGIN =
  (process.env.DASHBOARD_ORIGIN || '')
    .replace(/\/+$/, '');

const BASE = 'https://api.upstox.com';

const MASTER_URL =
  'https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz';

const state = {
  stocks: [],
  options: [],
  indexes: [],

  signals: [],
  alerts: [],
  profitBooking: [],
  errors: [],

  instrumentReady: false,
  loading: false,
  running: false,

  lastScan: null,
  lastError: null,
  masterDate: null,
  optionCount: 0
};

let lastMasterDate = null;

const sleep = ms =>
  new Promise(resolve =>
    setTimeout(resolve, ms)
  );

function istDate(date = new Date()) {
  return new Intl.DateTimeFormat(
    'en-CA',
    {
      timeZone: 'Asia/Kolkata',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit'
    }
  ).format(date);
}

function expiryOf(value) {
  if (!value) return '';

  if (typeof value === 'number') {
    return istDate(new Date(value));
  }

  return String(value).slice(0, 10);
}

function ramUsage() {
  return Math.round(
    process.memoryUsage().rss / 1048576
  );
}

function logMemory() {
  const ram = ramUsage();

  console.log('[RAM USAGE MB]', ram);

  if (ram > CONFIG.RAM_WARNING_MB) {
    console.warn('[RAM WARNING]', ram);
  }

  return ram;
}

function addError(message) {
  state.lastError = String(message);

  state.errors.push({
    message: String(message),
    time: new Date().toISOString()
  });

  if (state.errors.length > 50) {
    state.errors.shift();
  }
}

let nextApiTime = 0;

async function api(path) {

  if (!TOKEN) {
    throw new Error('UPSTOX TOKEN MISSING');
  }

  const delays = [30000, 60000, 120000];

  for (let attempt = 0; attempt <= 3; attempt++) {

    const now = Date.now();
    const slot = Math.max(now, nextApiTime);

    nextApiTime = slot + 1000;

    await sleep(Math.max(0, slot - now));

    const response = await fetch(
      BASE + path,
      {
        headers: {
          Authorization: `Bearer ${TOKEN}`,
          Accept: 'application/json'
        },
        signal: AbortSignal.timeout(30000)
      }
    );

    if (response.status === 429) {

      await response.body?.cancel();

      if (attempt === 3) {
        throw new Error('UPSTOX RATE LIMIT');
      }

      console.log(
        '[RATE LIMIT BACKOFF]',
        delays[attempt]
      );

      nextApiTime = Math.max(
        nextApiTime,
        Date.now() + delays[attempt]
      );

      await sleep(delays[attempt]);

      continue;
    }

    if (!response.ok) {

      await response.body?.cancel();

      throw new Error(
        'UPSTOX HTTP ' + response.status
      );
    }

    return await response.json();
  }
}

// ---------- PART 2 START ----------
// LOW MEMORY INSTRUMENT LOADER

async function* streamInstruments() {

  const response = await fetch(
    MASTER_URL,
    {
      signal: AbortSignal.timeout(180000)
    }
  );

  if (!response.ok || !response.body) {
    throw new Error(
      'MASTER DOWNLOAD FAILED: ' +
      response.status
    );
  }

  const source =
    Readable.fromWeb(response.body);

  const gunzip = zlib.createGunzip();

  source.on('error', error => {
    gunzip.destroy(error);
  });

  const stream = source.pipe(gunzip);

  stream.setEncoding('utf8');

  let item = '';
  let depth = 0;
  let inString = false;
  let escaped = false;

  try {

    for await (const chunk of stream) {

      for (const char of chunk) {

        if (depth === 0) {

          if (char === '{') {
            item = '{';
            depth = 1;
          }

          continue;
        }

        item += char;

        if (item.length > 1048576) {
          throw new Error(
            'MASTER RECORD TOO LARGE'
          );
        }

        if (inString) {

          if (escaped) {
            escaped = false;
          } else if (char === '\\') {
            escaped = true;
          } else if (char === '"') {
            inString = false;
          }

          continue;
        }

        if (char === '"') {

          inString = true;

        } else if (char === '{') {

          depth++;

        } else if (char === '}') {

          depth--;

          if (depth === 0) {

            const record = JSON.parse(item);

            item = '';

            yield record;
          }
        }
      }
    }

    if (depth !== 0) {
      throw new Error(
        'INCOMPLETE MASTER DATA'
      );
    }

  } finally {

    source.destroy();
    gunzip.destroy();
  }
}

// NSE F&O STOCKS ONLY

async function loadInstruments() {

  if (state.loading) return false;

  state.loading = true;

  console.log(
    '[LOW MEMORY INSTRUMENT LOADING]'
  );

  const today = istDate();

  const futuresMap = new Map();
  const optionsMap = new Map();

  let processed = 0;

  try {

    for await (const x of streamInstruments()) {

      processed++;

      if (processed % 10000 === 0) {

        await sleep(1);

        logMemory();
      }

      if (x.segment !== 'NSE_FO') {
        continue;
      }

      if (x.underlying_type !== 'EQUITY') {
        continue;
      }

      if (
        !x.underlying_key ||
        !x.underlying_key.startsWith('NSE_EQ|') ||
        !x.instrument_key
      ) {
        continue;
      }

      const expiry = expiryOf(x.expiry);

      if (!expiry || expiry <= today) {
        continue;
      }

      const type = x.instrument_type;

      const symbol = x.underlying_symbol;

      if (!symbol) continue;

      // NEAREST STOCK FUTURE

      if (type === 'FUT') {

        const old = futuresMap.get(
          x.underlying_key
        );

        if (!old || expiry < old.expiry) {

          futuresMap.set(
            x.underlying_key,
            {
              symbol,

              name: x.name || symbol,

              marketType: 'STOCK',

              instrumentKey:
                x.underlying_key,

              underlyingKey:
                x.underlying_key,

              futureKey:
                x.instrument_key,

              expiry,

              lotSize:
                Number(x.lot_size || 0)
            }
          );
        }
      }

      // CE PE OPTION CONTRACTS

      if (type === 'CE' || type === 'PE') {

        const strike = Number(x.strike_price);

        const lot = Number(x.lot_size);

        if (
          !Number.isFinite(strike) ||
          strike <= 0 ||
          !Number.isInteger(lot) ||
          lot <= 0
        ) {
          continue;
        }

        optionsMap.set(
          x.instrument_key,
          {
            instrument_key:
              x.instrument_key,

            underlying_key:
              x.underlying_key,

            underlying_symbol:
              symbol,

            trading_symbol:
              x.trading_symbol,

            segment: 'NSE_FO',

            instrument_type: type,

            strike_price: strike,

            lot_size: lot,

            expiry
          }
        );
      }
    }

    const stocks =
      Array.from(futuresMap.values());

    const options = [];

    for (const option of optionsMap.values()) {

      if (
        futuresMap.has(option.underlying_key)
      ) {
        options.push(option);
      }
    }

    if (
      stocks.length === 0 ||
      options.length === 0
    ) {
      throw new Error(
        'NSE F&O INSTRUMENTS EMPTY'
      );
    }

    state.stocks = stocks;
    state.options = options;
    state.indexes = [];

    state.optionCount = options.length;

    state.instrumentReady = true;
    state.masterDate = today;

    lastMasterDate = today;

    console.log(
      '[INSTRUMENT LOADING SUCCESS]'
    );

    console.log(
      '[NSE F&O STOCKS]',
      state.stocks.length
    );

    console.log(
      '[OPTION CONTRACTS]',
      state.options.length
    );

    console.log('[INDEXES]', 0);

    logMemory();

    return true;

  } catch (error) {

    addError(error.message);

    console.error(
      '[INSTRUMENT LOAD ERROR]',
      error.message
    );

    return false;

  } finally {

    futuresMap.clear();
    optionsMap.clear();

    state.loading = false;
  }
}

async function ensureInstruments() {

  if (
    state.instrumentReady &&
    state.masterDate === istDate()
  ) {
    return true;
  }

  return await loadInstruments();
}

// ---------- PART 3 START ----------
// LIVE CANDLES + EMA + OI + VOLUME

function btstAverage(values) {

  if (!values.length) return 0;

  return values.reduce(
    (a, b) => a + b, 0
  ) / values.length;
}

function btstEMA(values, period) {

  if (values.length < period) {
    return [];
  }

  const result =
    new Array(period - 1).fill(null);

  const multiplier = 2 / (period + 1);

  let ema = btstAverage(
    values.slice(0, period)
  );

  result.push(ema);

  for (let i = period; i < values.length; i++) {

    ema =
      values[i] * multiplier +
      ema * (1 - multiplier);

    result.push(ema);
  }

  return result;
}

// COMPLETED 5 MINUTE CANDLES

function normalizeBTSTCandles(rows) {

  const now = Date.now();
  const map = new Map();

  for (const row of rows || []) {

    if (!Array.isArray(row)) continue;

    const time = Date.parse(row[0]);

    if (!Number.isFinite(time)) continue;

    if (time + 300000 > now) continue;

    const candle = {

      time: row[0],

      timestamp: time,

      open: Number(row[1]),

      high: Number(row[2]),

      low: Number(row[3]),

      close: Number(row[4]),

      volume: Number(row[5] || 0),

      oi: Number(row[6] || 0)
    };

    if (
      !Number.isFinite(candle.close) ||
      candle.close <= 0 ||
      !Number.isFinite(candle.volume) ||
      !Number.isFinite(candle.oi) ||
      candle.volume < 0 ||
      candle.oi < 0
    ) continue;

    map.set(time, candle);
  }

  return Array.from(map.values()).sort(
    (a, b) => a.timestamp - b.timestamp
  );
}

// LIVE UPSTOX CANDLES

async function getBTSTLiveCandles(key) {

  const path =
    '/v3/historical-candle/intraday/' +
    encodeURIComponent(key) +
    '/minutes/5';

  const data = await api(path);

  return normalizeBTSTCandles(
    data?.data?.candles || []
  );
}

// TECHNICAL CONFIRMATION

function analyseBTST(
  item,
  stockCandles,
  futureCandles
) {

  if (
    stockCandles.length < 25 ||
    futureCandles.length < 2
  ) return null;

  const current = stockCandles.at(-1);

  const previous = stockCandles.at(-2);

  // LIVE CANDLE FRESHNESS

  const age =
    Date.now() -
    current.timestamp -
    300000;

  if (
    age < 0 ||
    age >= 300000 ||
    istDate(new Date(current.timestamp)) !== istDate()
  ) return null;

  if (
    current.timestamp -
    previous.timestamp !== 300000
  ) return null;

  // MATCH STOCK AND FUTURE CANDLES

  const future = futureCandles.find(
    c => c.timestamp === current.timestamp
  );

  const previousFuture = futureCandles.find(
    c => c.timestamp === previous.timestamp
  );

  if (!future || !previousFuture) {
    return null;
  }

  const closes =
    stockCandles.map(c => c.close);

  const ema9 = btstEMA(
    closes,
    CONFIG.EMA_FAST
  );

  const ema15 = btstEMA(
    closes,
    CONFIG.EMA_SLOW
  );

  const fast = ema9.at(-1);

  const slow = ema15.at(-1);

  const previousFast = ema9.at(-2);

  const previousSlow = ema15.at(-2);

  // EXACT EMA 9/15 CROSS

  const crossUp =
    previousFast <= previousSlow &&
    fast > slow;

  const crossDown =
    previousFast >= previousSlow &&
    fast < slow;

  // FUTURES OPEN INTEREST

  const oi = future.oi;

  const previousOI = previousFuture.oi;

  const changeOI = oi - previousOI;

  const oiIncrease =
    oi > 0 &&
    previousOI > 0 &&
    oi > previousOI;

  const positiveChangeOI =
    changeOI > 0;

  const oiChangePercent =
    previousOI > 0
      ? changeOI / previousOI * 100
      : 0;

  // VOLUME CONFIRMATION

  const averageVolume = btstAverage(
    stockCandles
      .slice(-21, -1)
      .map(c => c.volume)
  );

  const volumeRatio =
    averageVolume > 0
      ? current.volume / averageVolume
      : 0;

  const volumeIncrease =
    volumeRatio >= CONFIG.VOLUME_MULTIPLIER;

  // PRICE CONFIRMATION

  const priceIncrease =
    current.close > previous.close;

  const priceDecrease =
    current.close < previous.close;

  const priceChangePercent =
    (
      (current.close - previous.close) /
      previous.close
    ) * 100;

  // ALL 5 CONDITIONS REQUIRED

  const buyConditions = [

    crossUp,

    oiIncrease,

    positiveChangeOI,

    volumeIncrease,

    priceIncrease
  ];

  const sellConditions = [

    crossDown,

    oiIncrease,

    positiveChangeOI,

    volumeIncrease,

    priceDecrease
  ];

  const buyCount =
    buyConditions.filter(Boolean).length;

  const sellCount =
    sellConditions.filter(Boolean).length;

  let signal = 'WAIT';

  if (buyCount === 5) {

    signal = 'BTST CE BUY';

  } else if (sellCount === 5) {

    signal = 'BTST PE BUY';
  }

  // TECHNICAL DEBUG LOG

  console.log('[BTST TECHNICAL CHECK]', {

    symbol: item.symbol,

    signal,

    emaCross: crossUp
      ? 'UP'
      : crossDown
        ? 'DOWN'
        : 'NONE',

    buyCount,

    sellCount,

    oi,

    previousOI,

    changeOI,

    volumeRatio:
      Number(volumeRatio.toFixed(2)),

    candleTime: current.time
  });

  if (signal === 'WAIT') {
    return null;
  }

  // TECHNICAL RESULT

  return {

    symbol: item.symbol,

    instrumentKey: item.instrumentKey,

    underlyingKey: item.underlyingKey,

    futureKey: item.futureKey,

    signal,

    direction:
      signal === 'BTST CE BUY'
        ? 'BULLISH'
        : 'BEARISH',

    optionType:
      signal === 'BTST CE BUY'
        ? 'CE'
        : 'PE',

    price: current.close,

    ema9: Number(fast.toFixed(2)),

    ema15: Number(slow.toFixed(2)),

    emaCross: crossUp ? 'UP' : 'DOWN',

    oi,

    previousOI,

    changeOI,

    oiChangePercent:
      Number(oiChangePercent.toFixed(2)),

    volume: current.volume,

    averageVolume:
      Math.round(averageVolume),

    volumeRatio:
      Number(volumeRatio.toFixed(2)),

    priceChangePercent:
      Number(priceChangePercent.toFixed(2)),

    conditions: {

      emaCross: true,

      oiIncrease,

      positiveChangeOI,

      volumeIncrease,

      priceDirection: true
    },

    conditionCount: 5,

    candleTime: current.time,

    newsConfirmed: false,

    technicalConfirmed: true
  };
}

// SINGLE STOCK SCAN

async function scanBTSTStock(item) {

  try {

    if (
      !item.instrumentKey ||
      !item.futureKey
    ) return null;

    const stockCandles =
      await getBTSTLiveCandles(
        item.instrumentKey
      );

    const futureCandles =
      await getBTSTLiveCandles(
        item.futureKey
      );

    return analyseBTST(
      item,
      stockCandles,
      futureCandles
    );

  } catch (error) {

    console.error(
      '[BTST STOCK ERROR]',
      item.symbol,
      error.message
    );

    return null;
  }
}

// ---------- PART 4 START ----------
// LIVE NEWS WEBSOCKET PRO V3

const BTST_NEWS_MAX_AGE =
  CONFIG.NEWS_CACHE_HOURS * 3600000;

const btstNewsCache = {
  items: [],
  updatedAt: 0,
  available: false
};

const newsMap = new Map();

let newsSocket = null;
let newsWSConnected = false;
let newsReconnectTimer = null;

let newsReconnectDelay =
  CONFIG.WS_RECONNECT_MS;

let btstNewsRequest = null;

let lastNewsHttpSuccess = 0;
let lastNewsHttpAttempt = 0;

let newsHttpStatus = 0;
let newsBlockedUntil = 0;

// ---------- NEWS CACHE CLEANUP ----------

function cleanBTSTNewsCache() {

  const now = Date.now();

  for (const [key, item] of newsMap) {

    const time = Date.parse(item.publishedAt);

    if (
      !Number.isFinite(time) ||
      time > now ||
      now - time > BTST_NEWS_MAX_AGE
    ) {

      newsMap.delete(key);
    }
  }

  const items = Array.from(
    newsMap.values()
  ).sort(
    (a, b) =>
      Date.parse(b.publishedAt) -
      Date.parse(a.publishedAt)
  );

  for (const item of items.slice(3000)) {

    newsMap.delete(item.cacheKey);
  }

  btstNewsCache.items = items
    .slice(0, 3000)
    .map(({ cacheKey, ...item }) => item);

  btstNewsCache.available =
    btstNewsCache.items.length > 0 &&
    (
      newsWSConnected ||
      (
        lastNewsHttpSuccess > 0 &&
        now - lastNewsHttpSuccess < 300000
      )
    );

  return btstNewsCache.items;
}

// ---------- STOCK SYMBOL MATCHING ----------

function findBTSTNewsSymbol(raw) {

  const normalize = value =>
    String(value || '')
      .toUpperCase()
      .replace(/\b(LIMITED|LTD)\b/g, '')
      .replace(/[^A-Z0-9]+/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();

  const headline = normalize(
    raw.title || raw.headline
  );

  if (!headline) return '';
  // COMPANY BUSINESS NEWS FILTER

  const businessPattern =
    /\b(PROFIT|LOSS|REVENUE|EARNINGS|RESULTS|ORDER|CONTRACT|DEAL|ACQUISITION|MERGER|DIVIDEND|GUIDANCE|APPROVAL|INVESTMENT|STAKE|DEFAULT|DEBT|REGULATORY|FRAUD|PENALTY|SALES|EXPANSION)\b/i;

  if (!businessPattern.test(headline)) {

    console.log(
      '[NEWS REJECT] NON BUSINESS NEWS'
    );

    return '';
  }
  // BROKER RECOMMENDATION REJECT

  const brokerPattern =
    /\b(RECOMMENDS?|TOP PICKS?|STOCK PICKS?|BUY CALL|SELL CALL|STOCKS TO BUY|BULLISH ON|BEARISH ON|TARGET PRICE|SEES NIFTY)\b/i;

  if (brokerPattern.test(headline)) {

    console.log(
      '[NEWS REJECT] BROKER RECOMMENDATION'
    );

    return '';
  }

  const explicit = normalize(
    raw.symbol || raw.ticker || ''
  );

  const matches = state.stocks.filter(x => {

    const symbol = normalize(x.symbol);

    const name = normalize(x.name);

    const symbolMatch =
      symbol.length >= 3 &&
      (' ' + headline + ' ')
        .includes(' ' + symbol + ' ');

    const nameMatch =
      name.length >= 5 &&
      (' ' + headline + ' ')
        .includes(' ' + name + ' ');

    return symbolMatch || nameMatch;
  });

  // MULTIPLE STOCK NEWS REJECT

  if (matches.length !== 1) {

    return '';
  }

  const stock = matches[0];

  if (
    explicit &&
    explicit !== normalize(stock.symbol)
  ) {

    return '';
  }

  return String(stock.symbol)
    .trim()
    .toUpperCase();
}

// ---------- NEWS DATE NORMALIZATION ----------

function getBTSTNewsDate(raw) {

  let value =
    raw.publishedAt ||
    raw.published_at ||
    raw.pubDate ||
    raw.pub_date ||
    '';

  value = String(value).trim();

  if (
    /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/
      .test(value)
  ) {

    value = value.replace(' ', 'T') + 'Z';
  }

  return Date.parse(value);
}

// ---------- DUPLICATE NEWS PROTECTION ----------
// ---------- SMART NEWS SENTIMENT ----------

function detectBTSTNewsSentiment(raw) {

  const headline = String(
    raw.headline || raw.title || ''
  ).toLowerCase();

  if (!headline) return 'neutral';

  const uncertainPattern =
    /\b(may|might|could|expected|expects|likely|rumou?r|speculation|unconfirmed|denies|denied)\b/i;

  if (uncertainPattern.test(headline)) {
    return 'neutral';
  }

  const negationPattern =
    /\b(no|not|never|without|fails? to|failed to)\b/i;

  if (negationPattern.test(headline)) {
    return 'neutral';
  }

  const positivePatterns = [

    /\b(wins?|bags?|secures?|awarded)\b.{0,60}\b(order|contract|deal)\b/i,

    /\b(net profit|quarterly profit|revenue)\b.{0,35}\b(rises?|jumps?|surges?|grows?|increases?)\b/i,

    /\b(raises?|increases?)\b.{0,30}\b(guidance|profit forecast)\b/i,

    /\b(receives?|gets?|secures?)\b.{0,40}\b(regulatory approval|usfda approval)\b/i,

    /\b(returns? to profit|turns? profitable)\b/i
  ];

  const negativePatterns = [

    /\b(net profit|quarterly profit|revenue)\b.{0,35}\b(falls?|drops?|declines?|slumps?|decreases?)\b/i,

    /\b(reports?|posts?)\b.{0,30}\b(net loss|quarterly loss)\b/i,

    /\b(loses?|cancels?)\b.{0,40}\b(order|contract|deal)\b/i,

    /\b(cuts?|lowers?|reduces?)\b.{0,30}\b(guidance|profit forecast)\b/i,

    /\b(defaults? on debt|fraud charges|regulatory ban)\b/i
  ];

  const positive = positivePatterns.some(
    pattern => pattern.test(headline)
  );

  const negative = negativePatterns.some(
    pattern => pattern.test(headline)
  );

  if (positive && negative) {
    return 'neutral';
  }

  const providerSentiment = String(
    raw.sentiment || ''
  ).trim().toLowerCase();

  if (positive) {

    if (
      providerSentiment === 'negative' ||
      providerSentiment === 'bearish'
    ) return 'neutral';

    return 'positive';
  }

  if (negative) {

    if (
      providerSentiment === 'positive' ||
      providerSentiment === 'bullish'
    ) return 'neutral';

    return 'negative';
  }

  return 'neutral';
      }
function addBTSTNews(raw) {

  if (!raw || typeof raw !== 'object') {
    return false;
  }

  const symbol = findBTSTNewsSymbol(raw);

  const headline = String(
    raw.headline || raw.title || ''
  ).trim().slice(0, 1000);

  const time = getBTSTNewsDate(raw);

  const now = Date.now();

  if (
    !symbol ||
    !headline ||
    !Number.isFinite(time) ||
    time > now ||
    now - time > BTST_NEWS_MAX_AGE
  ) return false;

  let sentiment =
  detectBTSTNewsSentiment(raw);
   // NEUTRAL NEWS CACHE REJECTION

  if (sentiment === 'neutral') {

    console.log(
      '[NEWS REJECT] NEUTRAL SENTIMENT',
      symbol
    );

    return false;
  }
  if (sentiment === 'bullish') {

    sentiment = 'positive';
  }

  if (sentiment === 'bearish') {

    sentiment = 'negative';
  }

  if (
    !['positive', 'negative', 'neutral']
      .includes(sentiment)
  ) {

    sentiment = 'neutral';
  }

  const cacheKey =
    symbol + '|' +
    headline.toLowerCase()
      .replace(/\s+/g, ' ');

  if (newsMap.has(cacheKey)) {

    return false;
  }

  newsMap.set(cacheKey, {

    cacheKey,

    symbol,

    headline,

    sentiment,

    publishedAt:
      new Date(time).toISOString(),

    url: String(
      raw.url || raw.link || ''
    ).slice(0, 2000)
  });

  btstNewsCache.updatedAt = now;

  cleanBTSTNewsCache();

  console.log('[LIVE NEWS ADDED]', {

    symbol,

    sentiment,

    headline
  });

  return true;
}

// ---------- NEWS MESSAGE HANDLER ----------

function processBTSTNewsMessage(data) {

  let items = [];

  if (Array.isArray(data)) {

    items = data;

  } else if (Array.isArray(data?.results)) {

    items = data.results;

  } else if (Array.isArray(data?.items)) {

    items = data.items;

  } else if (Array.isArray(data?.data)) {

    items = data.data;

  } else if (
    data?.data &&
    typeof data.data === 'object'
  ) {

    return processBTSTNewsMessage(data.data);

  } else if (
    data?.symbol ||
    data?.title ||
    data?.headline
  ) {

    items = [data];
  }

  let added = 0;

  for (const item of items.slice(0, 3000)) {

    if (addBTSTNews(item)) {

      added++;
    }
  }

  cleanBTSTNewsCache();

  return added;
}

// ---------- AUTOMATIC RECONNECT ----------

function scheduleNewsReconnect() {

  if (!NEWS_WS_URL) return;

  if (newsReconnectTimer) return;

  console.log(
    '[NEWS WS RECONNECT]',
    newsReconnectDelay + ' ms'
  );

  newsReconnectTimer = setTimeout(() => {

    newsReconnectTimer = null;

    startBTSTNewsWebSocket();

  }, newsReconnectDelay);

  newsReconnectDelay = Math.min(

    newsReconnectDelay * 2,

    CONFIG.WS_MAX_RECONNECT_MS
  );
}

// ---------- LIVE NEWS WEBSOCKET ----------

function startBTSTNewsWebSocket() {

  if (!NEWS_WS_URL) {

    console.log('[NEWS WS NOT CONFIGURED]');

    return;
  }

  if (typeof WebSocket === 'undefined') {

    console.error(
      '[NEWS WS ERROR] NODE 22 REQUIRED'
    );

    return;
  }

  if (
    newsSocket &&
    (
      newsSocket.readyState === 0 ||
      newsSocket.readyState === 1
    )
  ) return;

  try {

    const url = new URL(NEWS_WS_URL);

    if (url.protocol !== 'wss:') {

      console.error(
        '[NEWS WS ERROR] WSS URL REQUIRED'
      );

      return;
    }

    if (
      NEWS_API_KEY &&
      !url.searchParams.has('apikey')
    ) {

      url.searchParams.set(
        'apikey',
        NEWS_API_KEY
      );
    }

    const socket = new WebSocket(url.href);

    newsSocket = socket;

    const connectTimeout = setTimeout(() => {

      if (socket.readyState === 0) {

        socket.close();
      }

    }, 15000);

    socket.addEventListener('open', () => {

      if (newsSocket !== socket) return;

      clearTimeout(connectTimeout);

      newsWSConnected = true;

      newsReconnectDelay =
        CONFIG.WS_RECONNECT_MS;

      console.log('[NEWS WS CONNECTED]');

      cleanBTSTNewsCache();
    });

    socket.addEventListener(
      'message',
      async event => {

        try {

          if (newsSocket !== socket) return;

          let text;

          if (typeof event.data === 'string') {

            text = event.data;

          } else if (
            typeof event.data?.text === 'function'
          ) {

            if (event.data.size > 1048576) return;

            text = await event.data.text();

          } else {

            text = Buffer.from(
              event.data
            ).toString('utf8');
          }

          if (
            newsSocket !== socket ||
            text.length > 1048576
          ) return;

          const data = JSON.parse(text);

          processBTSTNewsMessage(data);

        } catch (error) {

          console.warn(
            '[NEWS MESSAGE REJECT]',
            error.message
          );
        }
      }
    );

    socket.addEventListener('error', () => {

      if (newsSocket !== socket) return;

      console.error('[NEWS WS ERROR]');

      newsWSConnected = false;

      cleanBTSTNewsCache();

      socket.close();
    });

    socket.addEventListener('close', () => {

      clearTimeout(connectTimeout);

      if (newsSocket !== socket) return;

      newsWSConnected = false;

      newsSocket = null;

      cleanBTSTNewsCache();

      console.log('[NEWS WS DISCONNECTED]');

      scheduleNewsReconnect();
    });

  } catch (error) {

    newsWSConnected = false;

    newsSocket = null;

    console.error(
      '[NEWS WS CONNECTION FAILED]'
    );

    scheduleNewsReconnect();
  }
}

// ---------- HTTP LIVE NEWS BACKUP ----------

async function fetchBTSTNews() {

  cleanBTSTNewsCache();

  if (btstNewsRequest) {

    return btstNewsRequest;
  }

  if (
    !NEWS_FEED_URL ||
    !state.instrumentReady ||
    Date.now() < newsBlockedUntil ||
    Date.now() - lastNewsHttpAttempt < 300000
  ) {

    return btstNewsCache.available
      ? btstNewsCache.items
      : [];
  }

  lastNewsHttpAttempt = Date.now();

  btstNewsRequest = (async () => {

    try {

      const newsUrl = new URL(NEWS_FEED_URL);

      if (newsUrl.protocol !== 'https:') {

        throw new Error('HTTPS NEWS URL REQUIRED');
      }

      if (NEWS_API_KEY) {

        newsUrl.searchParams.set(
          'apikey',
          NEWS_API_KEY
        );
      }

      const response = await fetch(

        newsUrl.toString(),

        {

          headers: {
            Accept: 'application/json'
          },

          signal: AbortSignal.timeout(30000)
        }
      );

      newsHttpStatus = response.status;

      // AUTHENTICATION ERROR PROTECTION

      if (
        response.status === 401 ||
        response.status === 403
      ) {

        newsBlockedUntil =
          Date.now() + 1800000;

        lastNewsHttpSuccess = 0;

        await response.body?.cancel();

        console.error(
          '[NEWS AUTH ERROR]',
          response.status
        );

        console.error(
          '[CHECK NEWS_API_KEY AND API PLAN]'
        );

        console.log(
          '[NEWS RETRY AFTER 30 MINUTES]'
        );

        cleanBTSTNewsCache();

        return btstNewsCache.available
          ? btstNewsCache.items
          : [];
      }

      // NEWS API RATE LIMIT

      if (response.status === 429) {

        newsBlockedUntil =
          Date.now() + 900000;

        await response.body?.cancel();

        console.warn(
          '[NEWS RATE LIMIT] RETRY AFTER 15 MIN'
        );

        return btstNewsCache.available
          ? btstNewsCache.items
          : [];
      }

      if (!response.ok) {

        await response.body?.cancel();

        throw new Error(
          'NEWS HTTP ' + response.status
        );
      }

      const data = await response.json();

      if (
        data?.status === 'error' ||
        (
          !Array.isArray(data) &&
          !Array.isArray(data?.results) &&
          !Array.isArray(data?.items) &&
          !Array.isArray(data?.data)
        )
      ) {

        throw new Error('INVALID NEWS FORMAT');
      }

      const added =
        processBTSTNewsMessage(data);

      lastNewsHttpSuccess = Date.now();

      newsBlockedUntil = 0;

      cleanBTSTNewsCache();

      console.log('[NEWS API SUCCESS]');

      console.log(
        '[LIVE NEWS HTTP BACKUP]',
        added
      );

      console.log(
        '[NEWS CACHE COUNT]',
        btstNewsCache.items.length
      );

    } catch (error) {

      console.error(
        '[NEWS API ERROR]',
        error.message
      );

      cleanBTSTNewsCache();
    }

    return btstNewsCache.available
      ? btstNewsCache.items
      : [];

  })();

  try {

    return await btstNewsRequest;

  } finally {

    btstNewsRequest = null;
  }
}

// ---------- STOCK NEWS FILTER ----------

async function getBTSTStockNews(symbol) {

  const items = await fetchBTSTNews();

  const name = String(symbol)
    .trim()
    .toUpperCase();

  return items.filter(
    x => x.symbol === name
  );
}

// ---------- NEWS SENTIMENT ----------

function analyseBTSTNews(items) {

  const unique = new Map();

  for (const item of items) {

    const key =
      item.headline.trim().toLowerCase();

    unique.set(key, item);
  }

  const news = Array.from(unique.values());

  const positive = news.filter(
    x => x.sentiment === 'positive'
  );

  const negative = news.filter(
    x => x.sentiment === 'negative'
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

  } else if (
    positive.length > 0 &&
    negative.length > 0
  ) {

    sentiment = 'MIXED';
  }

  return {

    sentiment,

    positiveCount: positive.length,

    negativeCount: negative.length,

    totalNews: news.length,

    headlines: news
  };
}

// ---------- FINAL NEWS CONFIRMATION ----------

async function confirmBTSTNews(result) {

  if (!result) return null;

  const items = await getBTSTStockNews(
    result.symbol
  );

  if (
    !btstNewsCache.available ||
    items.length === 0
  ) {

    console.log(

      '[BTST NEWS WAIT]',

      result.symbol,

      'NO LIVE NEWS'
    );

    return null;
  }

  const news = analyseBTSTNews(items);

  const bullishConfirmed =

    result.signal === 'BTST CE BUY' &&

    news.sentiment === 'POSITIVE';

  const bearishConfirmed =

    result.signal === 'BTST PE BUY' &&

    news.sentiment === 'NEGATIVE';

  if (
    !bullishConfirmed &&
    !bearishConfirmed
  ) {

    console.log('[BTST NEWS REJECT]', {

      symbol: result.symbol,

      signal: result.signal,

      sentiment: news.sentiment
    });

    return null;
  }

  console.log('[BTST NEWS CONFIRMED]', {

    symbol: result.symbol,

    signal: result.signal,

    sentiment: news.sentiment
  });

  return {

    ...result,

    newsConfirmed: true,

    newsSentiment: news.sentiment,

    positiveNews: news.positiveCount,

    negativeNews: news.negativeCount,

    totalNews: news.totalNews,

    headlines: news.headlines,

    gapExpectation:

      bullishConfirmed

        ? 'POSSIBLE GAP UP'

        : 'POSSIBLE GAP DOWN',

    status: 'NEWS_CONFIRMED'
  };
}

// ---------- TECHNICAL + NEWS SCANNER ----------

async function scanBTSTWithNews(item) {

  const technical =
    await scanBTSTStock(item);

  if (!technical) return null;

  return await confirmBTSTNews(technical);
}

// ---------- NEWS SERVICE START ----------

let newsServiceStarted = false;

function startBTSTNewsService() {

  if (newsServiceStarted) return;

  newsServiceStarted = true;

  startBTSTNewsWebSocket();

  fetchBTSTNews().catch(error => {

    addError(error.message);
  });

  setInterval(() => {

    cleanBTSTNewsCache();

    fetchBTSTNews().catch(error => {

      addError(error.message);
    });

  }, 60000);

  console.log('[LIVE NEWS SERVICE STARTED]');

  console.log('[NEWS CACHE] 24 HOURS');

  console.log('[DUPLICATE NEWS PROTECTION ON]');

  console.log('[NEWS AUTH PROTECTION ON]');
}

// ---------- PART 5 START ----------
// AUTOMATIC OPTION STRIKE SELECTION

function roundBTST(value) {

  return Math.round(value * 100) / 100;
}

// ---------- OPTION CHAIN ----------

async function getBTSTOptionChain(
  underlyingKey,
  expiry
) {

  const path =
    '/v2/option/chain?instrument_key=' +
    encodeURIComponent(underlyingKey) +
    '&expiry_date=' +
    encodeURIComponent(expiry);

  const response = await api(path);

  return Array.isArray(response?.data)
    ? response.data
    : [];
}

// ---------- AUTOMATIC STRIKE ----------

async function selectBTSTStrike(result) {

  if (
    !result ||
    !result.technicalConfirmed ||
    !result.newsConfirmed
  ) return null;

  const side = result.optionType;

  if (!['CE', 'PE'].includes(side)) {

    return null;
  }

  // MINIMUM 7 DAYS EXPIRY

  const minExpiry = istDate(

    new Date(Date.now() + 7 * 86400000)
  );

  const contracts = state.options.filter(x =>

    x.underlying_key ===
      result.underlyingKey &&

    x.instrument_type === side &&

    x.expiry >= minExpiry
  );

  if (!contracts.length) {

    console.log(

      '[BTST OPTION REJECT]',

      result.symbol,

      'NO VALID EXPIRY'
    );

    return null;
  }

  const expiry = contracts

    .map(x => x.expiry)

    .sort()[0];

  const contractMap = new Map(

    contracts

      .filter(x => x.expiry === expiry)

      .map(x => [

        x.instrument_key,

        x
      ])
  );

  const chain =
    await getBTSTOptionChain(

      result.underlyingKey,

      expiry
    );

  const selected = [];

  for (const row of chain) {

    const option = side === 'CE'

      ? row.call_options

      : row.put_options;

    if (!option) continue;

    const contract = contractMap.get(

      option.instrument_key
    );

    if (!contract) continue;

    const market =
      option.market_data || {};

    const greeks =
      option.option_greeks || {};

    const premium = Number(market.ltp);

    const bid = Number(market.bid_price);

    const ask = Number(market.ask_price);

    const delta = Number(greeks.delta);

    const oi = Number(market.oi);

    const volume = Number(market.volume);

    const strike =
      Number(contract.strike_price);

    const lotSize =
      Number(contract.lot_size);

    const spot =
      Number(row.underlying_spot_price);

    // VALID OPTION DATA

    if (
      ![

        premium,

        bid,

        ask,

        delta,

        oi,

        volume,

        strike,

        lotSize,

        spot

      ].every(Number.isFinite) ||

      premium < 5 ||

      bid <= 0 ||

      ask < bid ||

      oi <= 0 ||

      volume <= 0 ||

      spot <= 0 ||

      strike <= 0 ||

      !Number.isInteger(lotSize) ||

      lotSize <= 0

    ) continue;

    // OTM STRIKE ONLY

    const isOTM = side === 'CE'

      ? strike > spot

      : strike < spot;

    if (!isOTM) continue;

    // DELTA FILTER

    const deltaPass = side === 'CE'

      ? delta >= CONFIG.MIN_DELTA &&
        delta <= CONFIG.MAX_DELTA

      : delta <= -CONFIG.MIN_DELTA &&
        delta >= -CONFIG.MAX_DELTA;

    if (!deltaPass) continue;

    // BID ASK SPREAD

    const spread =

      ((ask - bid) / bid) * 100;

    if (
      spread > CONFIG.MAX_SPREAD
    ) continue;

    // CAPITAL AND RISK PROTECTION

    const premiumCost =

      ask * lotSize;

    const plannedRisk =

      premiumCost *

      CONFIG.STOP_LOSS_PERCENT / 100;

    if (
      premiumCost > CONFIG.CAPITAL ||

      plannedRisk > CONFIG.MAX_RISK

    ) continue;

    selected.push({

      optionSymbol:
        contract.trading_symbol,

      optionInstrumentKey:
        contract.instrument_key,

      optionType: side,

      strike,

      expiry,

      spotPrice: spot,

      premium,

      bid,

      ask,

      delta,

      optionOI: oi,

      optionVolume: volume,

      spread: roundBTST(spread),

      lotSize,

      distance:
        Math.abs(strike - spot),

      quoteFetchedAt:
        new Date().toISOString()
    });
  }

  // BEST STRIKE SELECTION

  selected.sort((a, b) =>

    a.distance - b.distance ||

    a.spread - b.spread ||

    b.optionVolume - a.optionVolume ||

    b.optionOI - a.optionOI
  );

  const best = selected[0];

  if (!best) {

    console.log(

      '[BTST OPTION REJECT]',

      result.symbol,

      'DELTA / SPREAD / RISK FILTER'
    );

    return null;
  }

  console.log(

    '[BTST OPTION SELECTED]',

    JSON.stringify(best)
  );

  return best;
}

// ---------- ENTRY SL TARGET ----------

function calculateBTSTLevels(option) {

  if (!option) return null;

  const entry =

    roundBTST(option.ask);

  const stopLoss = roundBTST(

    entry *

    (1 - CONFIG.STOP_LOSS_PERCENT / 100)
  );

  const target1 = roundBTST(

    entry *

    (1 + CONFIG.TARGET1_PERCENT / 100)
  );

  const target2 = roundBTST(

    entry *

    (1 + CONFIG.TARGET2_PERCENT / 100)
  );

  const quantity = option.lotSize;

  const riskPerLot = roundBTST(

    (entry - stopLoss) * quantity
  );

  const premiumCost = roundBTST(

    entry * quantity
  );

  if (
    !Number.isFinite(riskPerLot) ||

    entry <= 0 ||

    stopLoss <= 0 ||

    stopLoss >= entry ||

    riskPerLot > CONFIG.MAX_RISK ||

    premiumCost > CONFIG.CAPITAL

  ) return null;

  return {

    entry,

    stopLoss,

    target1,

    target2,

    quantity,

    lots: 1,

    riskPerLot,

    premiumCost,

    maxPremiumLoss: premiumCost,

    target1Profit: roundBTST(

      (target1 - entry) * quantity
    ),

    target2Profit: roundBTST(

      (target2 - entry) * quantity
    ),

    riskReward1: '1:1.5',

    riskReward2: '1:2.5',

    overnightRisk: true
  };
}

// ---------- FINAL BTST SIGNAL ----------

async function createBTSTSignal(result) {

  if (
    !result ||

    !result.technicalConfirmed ||

    !result.newsConfirmed ||

    !isBTSTScanTime()

  ) return null;

  try {

    const option =

      await selectBTSTStrike(result);

    if (!option) return null;

    const levels =

      calculateBTSTLevels(option);

    if (!levels) return null;

    // SIGNAL FRESHNESS CHECK

    const candleAge =

      Date.now() -

      Date.parse(result.candleTime) -

      300000;

    if (
      !Number.isFinite(candleAge) ||

      candleAge < 0 ||

      candleAge >= 300000
    ) {

      console.log(

        '[BTST STALE SIGNAL REJECT]',

        result.symbol
      );

      return null;
    }

    // RECHECK LATEST NEWS

    const confirmed =

      await confirmBTSTNews(result);

    if (!confirmed) return null;

    const finalAge =

      Date.now() -

      Date.parse(result.candleTime) -

      300000;

    const quoteAge =

      Date.now() -

      Date.parse(option.quoteFetchedAt);

    if (
      !Number.isFinite(finalAge) ||

      !Number.isFinite(quoteAge) ||

      finalAge < 0 ||

      finalAge >= 300000 ||

      quoteAge < 0 ||

      quoteAge > 30000 ||

      !isBTSTScanTime()

    ) {

      console.log(

        '[BTST FINAL FRESHNESS REJECT]',

        result.symbol
      );

      return null;
    }

    // FINAL SIGNAL OUTPUT

    const signal = {

      ...confirmed,

      ...option,

      ...levels,

      action:

        result.optionType === 'CE'

          ? 'BUY CE'

          : 'BUY PE',

      strategy: 'BTST',

      marketType: 'STOCK',

      tradeDate: istDate(),

      alertTime:

        new Date().toISOString(),

      status: 'SIGNAL_ONLY',

      profitBookingStatus:

        'NEXT_DAY_WATCH',

      autoOrder: false,

      dataSource: 'UPSTOX'
    };

    console.log(

      '[BTST FINAL SIGNAL]',

      JSON.stringify(signal)
    );

    return signal;

  } catch (error) {

    addError(error.message);

    console.error(

      '[BTST SIGNAL ERROR]',

      result.symbol,

      error.message
    );

    return null;
  }
}

// ---------- PART 6 START ----------
// AUTOMATIC BTST SCANNER
// NEXT DAY PROFIT BOOKING

let lastBTSTScanDate = '';

let profitMonitorRunning = false;

const BTST_MAX_SIGNALS = 1;

const BTST_SCAN_START =
  CONFIG.SCAN_HOUR * 60 +
  CONFIG.SCAN_MINUTE;

const BTST_SCAN_END = 928;

const btstDailySignals = new Set();

// ---------- IST MARKET TIME ----------

function getBTSTMarketTime() {

  const parts = new Intl.DateTimeFormat(
    'en-GB',
    {
      timeZone: 'Asia/Kolkata',

      weekday: 'short',

      hour: '2-digit',

      minute: '2-digit',

      hourCycle: 'h23'
    }
  ).formatToParts(new Date());

  const p = Object.fromEntries(

    parts.map(x => [

      x.type,

      x.value
    ])
  );

  return {

    date: istDate(),

    weekday: [

      'Mon',

      'Tue',

      'Wed',

      'Thu',

      'Fri'

    ].includes(p.weekday),

    minutes:

      Number(p.hour) * 60 +

      Number(p.minute)
  };
}

// ---------- SCAN TIME CHECK ----------

function isBTSTScanTime() {

  const t = getBTSTMarketTime();

  return (

    t.weekday &&

    t.minutes >= BTST_SCAN_START &&

    t.minutes < BTST_SCAN_END
  );
}

// ---------- MAIN BTST SCANNER ----------

async function scanBTST() {

  if (state.running) {

    return {
      status: 'ALREADY_RUNNING'
    };
  }

  if (!isBTSTScanTime()) {

    console.log(
      '[BTST OUTSIDE SCAN WINDOW]'
    );

    return {
      status: 'OUTSIDE_SCAN_TIME'
    };
  }

  const today = istDate();

  if (lastBTSTScanDate === today) {

    return {
      status: 'TODAY_SCAN_COMPLETED'
    };
  }

  state.running = true;

  state.lastScan =
    new Date().toISOString();

  let scanned = 0;

  const candidates = [];

  const output = [];

  try {

    console.log(

      '[BTST AUTO SCAN START]',

      today
    );

    // DAILY DUPLICATE PROTECTION

    for (const key of btstDailySignals) {

      if (!key.startsWith(today + '_')) {

        btstDailySignals.delete(key);
      }
    }

    // INSTRUMENT CHECK

    const ready =
      await ensureInstruments();

    if (!ready) {

      return {
        status: 'INSTRUMENTS_NOT_READY'
      };
    }

    // LIVE NEWS CHECK

    const news =
      await fetchBTSTNews();

    if (!news.length) {

      console.log(
        '[BTST WAIT] NO LIVE NEWS'
      );

      return {

        status: 'NO_LIVE_NEWS'
      };
    }

    // NEWS SHORTLIST

    const newsSymbols = new Set(

      news.filter(x =>

        [

          'positive',

          'negative',

          'bullish',

          'bearish'

        ].includes(x.sentiment)

      ).map(x => x.symbol)
    );

    const shortlist = state.stocks.filter(

      x => newsSymbols.has(

        String(x.symbol)
          .trim()
          .toUpperCase()
      )
    );

    console.log(

      '[BTST NEWS SHORTLIST]',

      shortlist.length
    );

    if (!shortlist.length) {

      console.log(
        '[BTST WAIT] NO QUALIFIED NEWS STOCKS'
      );

      return {
        status: 'NO_QUALIFIED_NEWS_STOCKS'
      };
    }

    // LOW MEMORY SCAN

    for (const item of shortlist) {

      if (!isBTSTScanTime()) {

        console.log(
          '[BTST SCAN WINDOW CLOSED]'
        );

        break;
      }

      scanned++;

      try {

        console.log(

          '[BTST SCAN PROGRESS]',

          scanned + '/' + shortlist.length,

          item.symbol
        );

        const result =

          await scanBTSTWithNews(item);

        if (result) {

          candidates.push(result);
        }

      } catch (error) {

        addError(error.message);
      }

      await sleep(250);
    }

    // BEST CANDIDATE RANKING

    function score(x) {

      return (

        Math.min(x.volumeRatio, 5) * 20 +

        Math.min(x.oiChangePercent, 10) * 3 +

        Math.abs(x.priceChangePercent) * 10
      );
    }

    candidates.sort(

      (a, b) => score(b) - score(a)
    );

    // FINAL SIGNAL

    for (const candidate of candidates) {

      if (!isBTSTScanTime()) break;

      if (
        output.length >= BTST_MAX_SIGNALS
      ) break;

      const key = [

        today,

        candidate.symbol,

        candidate.signal

      ].join('_');

      const alreadyExists =

        state.signals.some(

          x => x.tradeDate === today
        );

      if (

        alreadyExists ||

        btstDailySignals.has(key)

      ) continue;

      const signal =

        await createBTSTSignal(candidate);

      if (!signal) continue;

      // FINAL SCAN TIME PROTECTION

      if (!isBTSTScanTime()) {

        console.log(
          '[BTST FINAL SIGNAL TIME REJECT]'
        );

        break;
      }

      btstDailySignals.add(key);

      state.signals.unshift(signal);

      state.alerts.unshift(signal);

      state.signals =

        state.signals.slice(0, 100);

      state.alerts =

        state.alerts.slice(0, 100);

      output.push(signal);

      lastBTSTScanDate = today;

      saveBTSTHistory();

      console.log(

        '[BTST LIVE SIGNAL]',

        JSON.stringify(signal)
      );
    }

    // RETRY IF NO VALID SIGNAL

    if (

      output.length > 0 ||

      state.signals.some(

        x => x.tradeDate === today
      )
    ) {

      lastBTSTScanDate = today;
    }

    state.lastScan =

      new Date().toISOString();

    saveBTSTHistory();

    console.log(

      '[BTST SCAN COMPLETE]',

      {

        shortlisted: shortlist.length,

        scanned,

        candidates: candidates.length,

        signals: output.length
      }
    );

    logMemory();

    return {

      status: 'SUCCESS',

      scanned,

      candidates: candidates.length,

      signals: output,

      lastScan: state.lastScan
    };

  } catch (error) {

    addError(error.message);

    console.error(

      '[BTST SCAN ERROR]',

      error.message
    );

    return {

      status: 'ERROR',

      message: error.message
    };

  } finally {

    state.running = false;
  }
}

// ---------- AUTO 3:20 PM SCANNER ----------

function startBTSTAutoScanner() {

  setInterval(() => {

    if (!TOKEN) return;

    if (!isBTSTScanTime()) return;

    if (state.running) return;

    if (

      lastBTSTScanDate === istDate()

    ) return;

    scanBTST().catch(error => {

      addError(error.message);
    });

  }, 15000);

  console.log(

    '[BTST AUTO SCANNER STARTED]'
  );

  console.log(

    '[SCAN TIME] 03:20 PM IST'
  );

  console.log(

    '[SCAN WINDOW] 03:20 PM - 03:28 PM IST'
  );

  if (!isBTSTScanTime()) {

    console.log(

      '[BTST WAITING FOR NEXT SCAN WINDOW]'
    );
  }
}

// ---------- LIVE OPTION QUOTE ----------

async function getBTSTOptionQuote(key) {

  const response = await api(

    '/v2/market-quote/quotes?instrument_key=' +

    encodeURIComponent(key)
  );

  const quotes = Object.values(

    response?.data || {}
  );

  const quote = quotes.find(

    x => x.instrument_token === key
  );

  if (!quote) return null;

  const premium =

    Number(quote.last_price);

  const bid =

    Number(quote.depth?.buy?.[0]?.price);

  const rawTime =

    quote.last_trade_time;

  if (!rawTime) return null;

  let tradeTime;

  if (/^\d+$/.test(String(rawTime))) {

    tradeTime = Number(rawTime);

    if (tradeTime < 1e12) {

      tradeTime *= 1000;
    }

  } else {

    tradeTime = Date.parse(rawTime);
  }

  const age =

    Date.now() - tradeTime;

  if (

    !Number.isFinite(premium) ||

    !Number.isFinite(bid) ||

    !Number.isFinite(age) ||

    premium <= 0 ||

    bid <= 0 ||

    age < 0 ||

    age > 60000

  ) return null;

  return {

    premium,

    bid,

    tradeTime:

      new Date(tradeTime).toISOString()
  };
}

// ---------- NEXT DAY PROFIT BOOKING ----------

async function monitorBTSTProfit() {

  const t = getBTSTMarketTime();

  if (

    !TOKEN ||

    !t.weekday ||

    t.minutes < 555 ||

    t.minutes >= 930 ||

    profitMonitorRunning

  ) return;

  profitMonitorRunning = true;

  try {

    const pending = state.signals.filter(

      x =>

        x.tradeDate < t.date &&

        x.profitBookingStatus ===

          'NEXT_DAY_WATCH'
    );

    for (const signal of pending) {

      try {

        if (signal.expiry <= t.date) {

          signal.profitBookingStatus =

            'EXPIRY_REVIEW_REQUIRED';

          saveBTSTHistory();

          console.warn(

            '[BTST EXPIRY REVIEW]',

            signal.symbol
          );

          continue;
        }

        const quote =

          await getBTSTOptionQuote(

            signal.optionInstrumentKey
          );

        if (!quote) continue;

        // LIVE SELL EXIT PRICE

        const exitPrice = quote.bid;

        const points =

          exitPrice - signal.entry;

        const profitPercent =

          points / signal.entry * 100;

        const profitAmount =

          points * signal.quantity;

        signal.livePremium =

          quote.premium;

        signal.liveBid =

          exitPrice;

        signal.liveProfit =

          roundBTST(profitAmount);

        signal.liveProfitPercent =

          roundBTST(profitPercent);

        let reason = null;

        // TARGET 2

        if (

          exitPrice >= signal.target2
        ) {

          reason = 'TARGET_2_HIT';
        }

        // TARGET 1

        else if (

          exitPrice >= signal.target1
        ) {

          reason = 'TARGET_1_HIT';
        }

        // STOP LOSS

        else if (

          exitPrice <= signal.stopLoss
        ) {

          reason = 'STOP_LOSS_HIT';
        }

        // 9:25 AM EXIT REVIEW

        else if (t.minutes >= 565) {

          reason = 'TIME_EXIT_REVIEW';
        }

        console.log(

          '[BTST LIVE PROFIT]',

          {

            symbol: signal.symbol,

            entry: signal.entry,

            liveBid: exitPrice,

            profit: roundBTST(profitAmount),

            profitPercent:

              roundBTST(profitPercent)
          }
        );

        if (!reason) continue;

        // PROFIT BOOKING ALERT

        const alert = {

          title: 'BTST PROFIT BOOKING',

          symbol: signal.symbol,

          optionSymbol:

            signal.optionSymbol,

          optionInstrumentKey:

            signal.optionInstrumentKey,

          strike: signal.strike,

          optionType: signal.optionType,

          action: 'SELL_TO_CLOSE_REVIEW',

          reason,

          entry: signal.entry,

          exitPrice,

          bid: exitPrice,

          profitPoints:

            roundBTST(points),

          profitPercent:

            roundBTST(profitPercent),

          estimatedPnL:

            roundBTST(profitAmount),

          estimatedPnLPerLot:

            roundBTST(profitAmount),

          quantity: signal.quantity,

          tradeDate: signal.tradeDate,

          exitDate: t.date,

          alertTime:

            new Date().toISOString(),

          time:

            new Date().toISOString(),

          orderExecuted: false,

          dataSource: 'UPSTOX'
        };

        signal.profitBookingStatus =

          reason;

        signal.exitAlert = alert;

        state.profitBooking.unshift(alert);

        state.profitBooking =

          state.profitBooking.slice(0, 100);

        saveBTSTHistory();

        console.log(

          '[BTST PROFIT BOOKING ALERT]',

          JSON.stringify(alert)
        );

      } catch (error) {

        addError(error.message);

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

      addError(error.message);
    });

  }, 15000);

  console.log(

    '[NEXT DAY PROFIT MONITOR STARTED]'
  );
}

// ---------- PART 7 START ----------
// SERVER + HISTORY + WEBSOCKET

const crypto = require('crypto');

const HISTORY_FILE =
  process.env.HISTORY_FILE ||
  './btst-history.json';

let startupLoading = false;
let servicesStarted = false;
let shuttingDown = false;

// ---------- SIGNAL HISTORY SAVE ----------

function saveBTSTHistory() {

  try {

    const history = {

      signals:
        state.signals.slice(0, 100),

      alerts:
        state.alerts.slice(0, 100),

      profitBooking:
        state.profitBooking.slice(0, 100),

      lastScan: state.lastScan,

      lastBTSTScanDate,

      updatedAt:
        new Date().toISOString()
    };

    fs.writeFileSync(

      HISTORY_FILE + '.tmp',

      JSON.stringify(history)
    );

    fs.renameSync(

      HISTORY_FILE + '.tmp',

      HISTORY_FILE
    );

    return true;

  } catch (error) {

    console.error(

      '[HISTORY SAVE ERROR]',

      error.message
    );

    return false;
  }
}

// ---------- SIGNAL HISTORY LOAD ----------

function loadBTSTHistory() {

  try {

    if (!fs.existsSync(HISTORY_FILE)) {

      console.log('[NEW SIGNAL HISTORY]');

      return;
    }

    const data = JSON.parse(

      fs.readFileSync(

        HISTORY_FILE,

        'utf8'
      )
    );

    state.signals =

      Array.isArray(data.signals)

        ? data.signals.slice(0, 100)

        : [];

    state.alerts =

      Array.isArray(data.alerts)

        ? data.alerts.slice(0, 100)

        : [];

    state.profitBooking =

      Array.isArray(data.profitBooking)

        ? data.profitBooking.slice(0, 100)

        : [];

    state.lastScan =

      data.lastScan || null;

    lastBTSTScanDate =

      data.lastBTSTScanDate || '';

    console.log(

      '[SIGNAL HISTORY LOADED]',

      state.signals.length
    );

  } catch (error) {

    console.error(

      '[HISTORY LOAD ERROR]',

      error.message
    );
  }
}

// ---------- RAM PROTECTION ----------

function startRAMProtection() {

  setInterval(() => {

    if (shuttingDown) return;

    const ram = ramUsage();

    cleanBTSTNewsCache();

    if (
      ram < CONFIG.RAM_WARNING_MB
    ) return;

    console.warn(

      '[HIGH RAM WARNING]',

      ram + ' MB'
    );

    state.errors =

      state.errors.slice(-20);

    state.signals =

      state.signals.slice(0, 100);

    state.alerts =

      state.alerts.slice(0, 100);

    state.profitBooking =

      state.profitBooking.slice(0, 100);

    if (!state.running) {

      saveBTSTHistory();

      if (typeof global.gc === 'function') {

        global.gc();
      }
    }

  }, 30000);

  console.log('[RAM MONITOR STARTED]');
}

// ---------- HEALTH STATUS ----------

function getBTSTHealth() {

  cleanBTSTNewsCache();

  return {

    status: 'OK',

    version: CONFIG.VERSION,

    tokenConfigured:

      Boolean(TOKEN),

    apiKeyConfigured:

      Boolean(SCANNER_API_KEY),

    newsConfigured:

      Boolean(

        NEWS_WS_URL ||

        NEWS_FEED_URL
      ),

    newsApiKeyConfigured:

      Boolean(NEWS_API_KEY),

    newsWebSocketConnected:

      newsWSConnected,

    newsHttpStatus,

    newsRetryBlocked:

      Date.now() < newsBlockedUntil,

    scanWindowOpen:

      isBTSTScanTime(),

    historyStorage:

      'LOCAL_JSON',

    newsAvailable:

      btstNewsCache.available,

    newsCacheCount:

      btstNewsCache.items.length,

    newsCacheHours:

      CONFIG.NEWS_CACHE_HOURS,

    newsLastUpdated:

      btstNewsCache.updatedAt

        ? new Date(

            btstNewsCache.updatedAt

          ).toISOString()

        : null,

    instrumentReady:

      state.instrumentReady,

    stocks: state.stocks.length,

    options: state.options.length,

    indexes: 0,

    loading: state.loading,

    running: state.running,

    lastScan: state.lastScan,

    lastError: state.lastError,

    masterDate: state.masterDate,

    ramMB: ramUsage(),

    totalSignals:

      state.signals.length,

    profitBookingCount:

      state.profitBooking.length,

    scanTime: '03:20 PM IST',

    scanWindow:

      '03:20 PM - 03:28 PM IST',

    autoOrder: false,

    time:

      new Date().toISOString()
  };
}

// ---------- JSON RESPONSE ----------

function sendJSON(res, status, data) {

  res.writeHead(status, {

    'Content-Type':

      'application/json; charset=utf-8',

    'Cache-Control': 'no-store',

    'X-Content-Type-Options': 'nosniff'
  });

  res.end(JSON.stringify(data));
}

// ---------- API KEY SECURITY ----------

function validScannerKey(req) {

  if (!SCANNER_API_KEY) return false;

  const supplied = String(

    req.headers['x-api-key'] || ''
  );

  const a = Buffer.from(supplied);

  const b = Buffer.from(

    SCANNER_API_KEY
  );

  return (

    a.length === b.length &&

    crypto.timingSafeEqual(a, b)
  );
}

// ---------- HTTP SERVER ----------

const server = http.createServer(

  async (req, res) => {

    try {

      const origin = req.headers.origin;

      res.setHeader('Vary', 'Origin');

      if (origin) {

        if (

          !DASHBOARD_ORIGIN ||

          origin !== DASHBOARD_ORIGIN
        ) {

          return sendJSON(res, 403, {

            error: 'ORIGIN_NOT_ALLOWED'
          });
        }

        res.setHeader(

          'Access-Control-Allow-Origin',

          DASHBOARD_ORIGIN
        );

        res.setHeader(

          'Access-Control-Allow-Headers',

          'Content-Type, x-api-key'
        );

        res.setHeader(

          'Access-Control-Allow-Methods',

          'GET, OPTIONS'
        );
      }

      if (req.method === 'OPTIONS') {

        res.writeHead(204);

        return res.end();
      }

      if (req.method !== 'GET') {

        return sendJSON(res, 405, {

          error: 'METHOD_NOT_ALLOWED'
        });
      }

      const url = new URL(

        req.url,

        'http://localhost'
      );

      const path = url.pathname;

      // ---------- HOME ----------

      if (path === '/') {

        return sendJSON(res, 200, {

          status: 'ONLINE',

          version: CONFIG.VERSION,

          message:

            'BTST PRO V3 WEBSOCKET',

          endpoints: [

            '/health',

            '/api/market/status',

            '/api/market/instruments',

            '/api/market/scan',

            '/api/market/signals',

            '/api/market/alerts',

            '/api/market/profit-booking',

            '/api/market/news'
          ]
        });
      }

      // ---------- PUBLIC HEALTH ----------

      if (path === '/health') {

        return sendJSON(res, 200, {

          status: 'OK',

          version: CONFIG.VERSION,

          instrumentReady:

            state.instrumentReady,

          stocks:

            state.stocks.length,

          options:

            state.options.length,

          newsWebSocketConnected:

            newsWSConnected,

          newsHttpStatus,

          newsCacheCount:

            cleanBTSTNewsCache().length,

          scanWindowOpen:

            isBTSTScanTime(),

          lastScan:

            state.lastScan,

          ramMB:

            ramUsage(),

          time:

            new Date().toISOString()
        });
      }

      // ---------- PROTECTED API ----------

      if (!validScannerKey(req)) {

        return sendJSON(res, 401, {

          error: 'UNAUTHORIZED'
        });
      }

      // ---------- SCANNER STATUS ----------

      if (path === '/api/market/status') {

        return sendJSON(

          res,

          200,

          getBTSTHealth()
        );
      }

      // ---------- INSTRUMENT STATUS ----------

      if (

        path === '/api/market/instruments'
      ) {

        return sendJSON(res, 200, {

          status: 'SUCCESS',

          stocks:

            state.stocks.length,

          options:

            state.options.length,

          indexes: 0,

          instrumentReady:

            state.instrumentReady,

          masterDate:

            state.masterDate,

          data: state.stocks
        });
      }

      // ---------- MANUAL SCAN ----------

      if (path === '/api/market/scan') {

        if (shuttingDown) {

          return sendJSON(res, 503, {

            status: 'SERVER_SHUTTING_DOWN'
          });
        }

        if (!isBTSTScanTime()) {

          return sendJSON(res, 200, {

            status: 'OUTSIDE_SCAN_TIME',

            scanTime:

              '03:20 PM - 03:28 PM IST'
          });
        }

        const result = await scanBTST();

        return sendJSON(

          res,

          200,

          result
        );
      }

      // ---------- LIVE SIGNALS ----------

      if (path === '/api/market/signals') {

        return sendJSON(res, 200, {

          status: 'SUCCESS',

          total:

            state.signals.length,

          signals:

            state.signals,

          data:

            state.signals,

          lastScan:

            state.lastScan
        });
      }

      // ---------- LIVE ALERTS ----------

      if (path === '/api/market/alerts') {

        return sendJSON(res, 200, {

          status: 'SUCCESS',

          total:

            state.alerts.length,

          alerts:

            state.alerts,

          data:

            state.alerts
        });
      }

      // ---------- PROFIT BOOKING ----------

      if (

        path === '/api/market/profit-booking'
      ) {

        return sendJSON(res, 200, {

          status: 'SUCCESS',

          total:

            state.profitBooking.length,

          profitBooking:

            state.profitBooking,

          data:

            state.profitBooking
        });
      }

      // ---------- LIVE NEWS DASHBOARD ----------

      if (path === '/api/market/news') {

        const news =

          await fetchBTSTNews();

        return sendJSON(res, 200, {

          status: 'SUCCESS',

          websocketConnected:

            newsWSConnected,

          newsHttpStatus,

          newsAvailable:

            btstNewsCache.available,

          total: news.length,

          news: news.slice(0, 100),

          data: news.slice(0, 100)
        });
      }

      // ---------- UNKNOWN ENDPOINT ----------

      return sendJSON(res, 404, {

        error: 'NOT_FOUND'
      });

    } catch (error) {

      addError(error.message);

      console.error(

        '[SERVER ERROR]',

        error.message
      );

      if (!res.headersSent) {

        return sendJSON(res, 500, {

          error: 'SERVER_ERROR'
        });
      }

      res.end();
    }
  }
);

// ---------- INITIALIZE BTST ----------

async function initializeBTST() {

  if (startupLoading || shuttingDown) return;

  startupLoading = true;

  try {

    console.log(

      '[BTST INITIALIZING]'
    );

    const ready =

      await ensureInstruments();

    if (!ready) {

      console.error(

        '[INSTRUMENTS NOT READY]'
      );

      return;
    }

    if (shuttingDown) return;

    if (!servicesStarted) {

      servicesStarted = true;

      startBTSTAutoScanner();

      startProfitMonitor();

      // START NEWS AFTER INSTRUMENT LOAD

      startBTSTNewsService();
    }

    console.log('[BTST SCANNER READY]');

    if (!isBTSTScanTime()) {

      console.log(

        '[BTST WAITING FOR NEXT SCAN WINDOW]'
      );
    }

    if (

      getBTSTMarketTime().minutes >=

      BTST_SCAN_END
    ) {

      console.log(

        '[BTST SCAN WINDOW CLOSED]'
      );
    }

    logMemory();

  } catch (error) {

    addError(error.message);

    console.error(

      '[INITIALIZATION ERROR]',

      error.message
    );

  } finally {

    startupLoading = false;
  }
}

// ---------- SERVER START ----------

function start() {

  server.listen(

    CONFIG.PORT,

    '0.0.0.0',

    () => {

      console.log(

        '[SERVER STARTED]',

        CONFIG.PORT
      );

      console.log(

        '[VERSION]',

        CONFIG.VERSION
      );

      console.log(

        '[NSE F&O STOCKS ONLY]'
      );

      console.log(

        '[EMA 9/15 EXACT CROSS]'
      );

      console.log(

        '[FUTURES OI INCREASE REQUIRED]'
      );

      console.log(

        '[VOLUME 1.5X REQUIRED]'
      );

      console.log(

        '[LIVE NEWS REQUIRED]'
      );

      console.log(

        '[AUTO SCAN 03:20 PM IST]'
      );

      console.log(

        '[AUTO ORDER DISABLED]'
      );

      console.log(

        '[MANUAL TRADE ONLY]'
      );

      if (!TOKEN) {

        console.warn(

          '[UPSTOX TOKEN MISSING]'
        );
      }

      if (!SCANNER_API_KEY) {

        console.warn(

          '[SCANNER API KEY MISSING]'
        );
      }

      if (!NEWS_API_KEY) {

        console.warn(

          '[NEWS API KEY MISSING]'
        );
      }

      // LOAD SIGNAL HISTORY

      loadBTSTHistory();

      // RAM PROTECTION

      startRAMProtection();

      // LOAD INSTRUMENTS AND SERVICES

      initializeBTST();

      // AUTOMATIC MASTER REFRESH

      setInterval(() => {

        if (shuttingDown) return;

        if (

          !startupLoading &&

          !state.running &&

          !state.loading &&

          (

            !state.instrumentReady ||

            state.masterDate !== istDate()
          )
        ) {

          initializeBTST();
        }

      }, 60000);

      // AUTOMATIC HISTORY SAVE

      setInterval(() => {

        if (shuttingDown) return;

        saveBTSTHistory();

      }, 60000);

      logMemory();
    }
  );
}

// ---------- SAFE SHUTDOWN ----------

function shutdownBTST() {

  if (shuttingDown) return;

  shuttingDown = true;

  console.log('[BTST SAFE SHUTDOWN]');

  saveBTSTHistory();

  if (newsReconnectTimer) {

    clearTimeout(newsReconnectTimer);

    newsReconnectTimer = null;
  }

  if (newsSocket) {

    const socket = newsSocket;

    newsSocket = null;

    newsWSConnected = false;

    try {

      socket.close();

    } catch (_) {}
  }

  server.close(() => {

    process.exit(0);
  });

  setTimeout(() => {

    process.exit(0);

  }, 5000).unref();
}

process.on(

  'SIGTERM',

  shutdownBTST
);

process.on(

  'SIGINT',

  shutdownBTST
);

// ---------- SERVER ERROR ----------

server.on('error', error => {

  console.error(

    '[SERVER START ERROR]',

    error.message
  );

  process.exit(1);
});

// ---------- START APPLICATION ----------

start();

