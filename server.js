'use strict';

const express = require('express');
const axios = require('axios');
const https = require('https');
const crypto = require('crypto');
const fs = require('fs');
const fsp = require('fs/promises');
const path = require('path');
const cors = require('cors');

require('events').EventEmitter.defaultMaxListeners = 250;

const CONFIG = {
  port: Number(process.env.PORT) || 3000,
  ttBlacklistPath: process.env.TT_BLACKLIST_PATH || path.join(__dirname, 'tiktok_blacklist.txt'),
  ttProfilesPath: process.env.TT_PROFILES_PATH || path.join(__dirname, 'tiktok_profiles_v5.json'),
  ttWhitelistPath: process.env.TT_WHITELIST_PATH || path.join(__dirname, 'tiktok_whitelist.txt'),
  ttBlockedPath: process.env.TT_BLOCKED_PATH || path.join(__dirname, 'tiktok_blocked.json'),
  corsOrigin: process.env.CORS_ORIGIN || '*',
  eulerApiKey: process.env.EULER_API_KEY || null,
  tiktok: {
    resolveTimeoutMs: 8500,
    blockTimeoutMs: 9000,
    blockConcurrency: 2,
    blockStaggerMs: 360,
    tikwmMinIntervalMs: 1150,
    // Shares needed before auto-block fires. 1 = block on the very first share.
    autoBlockMinShares: Math.max(1, Number(process.env.AUTO_BLOCK_MIN_SHARES) || 2),
    blockAttempts: 3,
    blockRetryBaseMs: Number(process.env.BLOCK_RETRY_BASE_MS) || 2500,
    reblockCooldownMs: 10 * 60 * 1000,
    maxSharers: 10000,
    resolveConcurrency: 3,
    connectTimeoutMs: 45000,
    // No data at all from TikTok for this long = the connection is dead, so reconnect.
    stallTimeoutMs: Number(process.env.STALL_TIMEOUT_MS) || 90000,
    reconnectDelaysMs: (process.env.RECONNECT_DELAYS_MS || '2000,5000,10000,20000,40000,60000')
      .split(',')
      .map(Number)
      .filter((n) => n > 0),
    // After TikTok says "stream ended", look again this many times (covers host drop-outs).
    offlineRechecks: 5,
    shareCountPollMs: Number(process.env.SHARE_CHECK_MS) || 60000,
    // Opt-in. Sends your TikTok login cookie to the third-party sign server (Euler Stream).
    authenticateWs: process.env.TT_AUTH_WS === '1',
    candidateIdcs: ['alisg', 'maliva', 'eu-ttp2', 'useast2a', 'useast1a'],
  },
};

// ============================================================================
// TELEMETRY & LOGGING
// ============================================================================
const telemetryRingBuffer = [];
function pushTelemetry(level, scope, message) {
  telemetryRingBuffer.push({
    id: crypto.randomUUID(),
    at: new Date().toISOString(),
    level,
    scope,
    message,
  });
  if (telemetryRingBuffer.length > 250) telemetryRingBuffer.shift();
}

const log = {
  info: (...a) => {
    const msg = a.join(' ');
    console.log(`[${new Date().toISOString()}] [info]`, msg);
    pushTelemetry('info', 'system', msg);
  },
  warn: (...a) => {
    const msg = a.join(' ');
    console.warn(`[${new Date().toISOString()}] [warn]`, msg);
    pushTelemetry('warn', 'system', msg);
  },
  error: (...a) => {
    const msg = a.join(' ');
    console.error(`[${new Date().toISOString()}] [error]`, msg);
    pushTelemetry('error', 'system', msg);
  },
};

const delay = (ms) => new Promise((res) => setTimeout(res, ms));

const httpsAgent = new https.Agent({
  keepAlive: true,
  keepAliveMsecs: 60000,
  maxSockets: 128,
  rejectUnauthorized: true,
});

function parseJsonSafe64(rawText) {
  if (typeof rawText !== 'string') return rawText;
  const patched = rawText.replace(
    /("(?:id|user_id|userId|uid|target_uid|user_id_str|idStr|roomId|room_id)"\s*:\s*)(-?\d{15,})/g,
    '$1"$2"'
  );
  return JSON.parse(patched);
}

const tiktokHttp = axios.create({
  httpsAgent,
  timeout: CONFIG.tiktok.resolveTimeoutMs,
  headers: {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    Accept: 'application/json, text/plain, */*',
    'Accept-Language': 'en-US,en;q=0.9',
  },
  transformResponse: [
    (data) => {
      if (typeof data === 'string') {
        const trimmed = data.trim();
        if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
          try {
            return parseJsonSafe64(data);
          } catch (e) {
            return data;
          }
        }
      }
      return data;
    },
  ],
  validateStatus: () => true,
});

function toNumericIdString(val) {
  if (val === null || val === undefined) return '';
  if (typeof val === 'string') {
    const t = val.trim();
    return /^\d+$/.test(t) && t !== '0' ? t : '';
  }
  if (typeof val === 'bigint') {
    return val > 0n ? val.toString() : '';
  }
  if (typeof val === 'number') {
    if (!Number.isFinite(val) || val <= 0) return '';
    try {
      return BigInt(Math.trunc(val)).toString();
    } catch (e) {
      return '';
    }
  }
  if (typeof val === 'object') {
    if (typeof val.low === 'number' && typeof val.high === 'number') {
      try {
        const h = BigInt(val.high >>> 0);
        const l = BigInt(val.low >>> 0);
        const c = (h * 4294967296n) + l;
        if (c > 0n) return c.toString();
      } catch (e) {}
    }
    if (typeof val.toString === 'function') {
      const s = String(val.toString()).trim();
      if (/^\d+$/.test(s) && s !== '0') return s;
    }
  }
  return '';
}

function isValidSecUid(sec) {
  return typeof sec === 'string' && sec.trim().startsWith('MS4wLjAB') && sec.trim().length > 20;
}

function normalizeTikTokHandle(raw) {
  return String(raw ? raw : '')
    .trim()
    .replace(/^@+/, '')
    .trim();
}

function parseUsernameList(input) {
  const rawItems = Array.isArray(input) ? input : [String(input ? input : '')];
  const out = [];
  const seen = new Set();

  for (const item of rawItems) {
    const parts = String(item ? item : '').split(/[\r\n,;\s]+/);
    for (const part of parts) {
      const clean = normalizeTikTokHandle(part).toLowerCase();
      if (clean.length >= 2 && !seen.has(clean)) {
        seen.add(clean);
        out.push(clean);
      }
    }
  }
  return out;
}

// ============================================================================
// PERSISTENT VERIFIED PROFILE CACHE
// ============================================================================
const tiktokProfileCache = new Map();

// Limits how many async tasks run at once; the rest wait their turn.
function createLimiter(max) {
  let active = 0;
  const waiting = [];
  const next = () => {
    if (active >= max || waiting.length === 0) return;
    active++;
    const { fn, resolve, reject } = waiting.shift();
    Promise.resolve()
      .then(fn)
      .then(resolve, reject)
      .finally(() => {
        active--;
        next();
      });
  };
  return (fn) =>
    new Promise((resolve, reject) => {
      waiting.push({ fn, resolve, reject });
      next();
    });
}
const resolveLimiter = createLimiter(CONFIG.tiktok.resolveConcurrency);

function loadProfileCacheFromDisk() {
  try {
    if (!fs.existsSync(CONFIG.ttProfilesPath)) return;
    const raw = parseJsonSafe64(fs.readFileSync(CONFIG.ttProfilesPath, 'utf8'));
    if (raw && typeof raw === 'object') {
      for (const [k, v] of Object.entries(raw)) {
        const uid = toNumericIdString(v?.userId);
        const sec = String(v?.secUid ? v.secUid : '').trim();
        if (uid && isValidSecUid(sec)) {
          tiktokProfileCache.set(k.toLowerCase(), {
            userId: uid,
            secUid: sec,
            at: Number(v.at) || Date.now(),
          });
        }
      }
    }
  } catch (e) {}
}

let profileSaveTimer = null;
function saveProfileCacheToDisk() {
  clearTimeout(profileSaveTimer);
  profileSaveTimer = setTimeout(() => {
    try {
      const obj = {};
      for (const [k, v] of tiktokProfileCache.entries()) {
        if (v.userId && isValidSecUid(v.secUid)) obj[k] = v;
      }
      fsp.writeFile(CONFIG.ttProfilesPath, JSON.stringify(obj)).catch(() => {});
    } catch (e) {}
  }, 1000);
}

function cacheTikTokProfile(uniqueId, userId, secUid) {
  const key = normalizeTikTokHandle(uniqueId).toLowerCase();
  if (!key || key.length < 2) return;
  const prev = tiktokProfileCache.get(key) || {};
  const nextUid = toNumericIdString(userId) || prev.userId || '';
  const nextSec = isValidSecUid(secUid) ? String(secUid).trim() : (prev.secUid || '');
  if (!nextUid && !nextSec) return;

  tiktokProfileCache.set(key, {
    userId: nextUid,
    secUid: nextSec,
    at: Date.now(),
  });
  if (nextUid && isValidSecUid(nextSec)) {
    saveProfileCacheToDisk();
  }
}

loadProfileCacheFromDisk();

// ============================================================================
// GLOBAL BLACKLIST
// ============================================================================
class TikTokBlacklist {
  constructor(filePath) {
    this.filePath = filePath;
    this.usernames = new Set();
    this.writeChain = Promise.resolve();
  }

  load() {
    try {
      if (!fs.existsSync(this.filePath)) {
        fs.writeFileSync(this.filePath, '');
        return;
      }
      const raw = fs.readFileSync(this.filePath, 'utf8');
      const valid = parseUsernameList(raw);
      this.usernames = new Set(valid);
      this.saveToDisk();
    } catch (e) {}
  }

  has(username) {
    return this.usernames.has(normalizeTikTokHandle(username).toLowerCase());
  }

  add(input) {
    const list = parseUsernameList(input);
    let added = 0;
    for (const clean of list) {
      if (!this.usernames.has(clean)) {
        this.usernames.add(clean);
        added++;
      }
    }
    if (added > 0) this.saveToDisk();
    return added;
  }

  replaceAll(input) {
    const list = parseUsernameList(input);
    this.usernames = new Set(list);
    this.saveToDisk();
    return this.usernames.size;
  }

  clear() {
    this.usernames.clear();
    this.saveToDisk();
  }

  saveToDisk() {
    const arr = Array.from(this.usernames);
    const content = arr.length ? arr.join('\n') + '\n' : '';
    this.writeChain = this.writeChain
      .then(() => fsp.writeFile(this.filePath, content))
      .catch(() => {});
  }

  all() {
    return Array.from(this.usernames);
  }
}

const ttBlacklist = new TikTokBlacklist(CONFIG.ttBlacklistPath);
ttBlacklist.load();

// People who must never be auto-blocked. One username per line in tiktok_whitelist.txt.
const ttWhitelist = new TikTokBlacklist(CONFIG.ttWhitelistPath);
ttWhitelist.load();

// Remembers which accounts TikTok actually confirmed as blocked (per logged-in account).
// Being on the blacklist only means "should be blocked"; this means "is blocked".
const blockedLog = {
  data: {},
  timer: null,
  load() {
    try {
      if (fs.existsSync(CONFIG.ttBlockedPath)) {
        this.data = JSON.parse(fs.readFileSync(CONFIG.ttBlockedPath, 'utf8')) || {};
      }
    } catch (e) {
      log.warn(`Could not read ${CONFIG.ttBlockedPath}: ${e.message}`);
    }
  },
  accountKey: (session) => session.auth.callerUserId || session.auth.accountName || 'default',
  at(session, key) {
    return this.data[this.accountKey(session)]?.[key] || 0;
  },
  mark(session, key) {
    const acc = this.accountKey(session);
    if (!this.data[acc]) this.data[acc] = {};
    this.data[acc][key] = Date.now();
    if (this.timer) return; // a save is already due; don't keep pushing it back during a burst
    this.timer = setTimeout(() => {
      this.timer = null;
      fsp
        .writeFile(CONFIG.ttBlockedPath, JSON.stringify(this.data))
        .catch((e) => log.warn(`Could not save blocked list: ${e.message}`));
    }, 1000);
  },
};
blockedLog.load();

// ============================================================================
// MULTI-TENANT SESSION MANAGER
// ============================================================================
class ClientSession {
  constructor(sessionId) {
    this.sessionId = sessionId;
    this.username = 'Operator';
    this.auth = {
      loggedIn: false,
      rawCookieInput: '',
      cookieHeader: '',
      ttCookieId: '',
      ttTargetIdc: 'alisg',
      csrfToken: '',
      msToken: '',
      callerUserId: '',
      callerSecUid: '',
      passportVerified: false,
      passportErrorCode: null,
      passportNote: 'Not connected',
      accountName: '',
      autoBlockSharers: false,
    };
    this.state = { connected: false, username: null, roomId: null, error: null };
    this.sharers = new Map();
    this.aliases = new Map(); // handle / numeric id / secUid (lowercase) -> sharers key
    this.connection = null;
    this.live = null; // LiveSupervisor
    this.autoQueue = new Map(); // sharers key -> entry waiting to be auto-blocked
    this.autoRunning = false;
    this.blockPausedReason = null;
    this.blockLimiter = createLimiter(CONFIG.tiktok.blockConcurrency);
    this.jobs = new Map();
    this.sseClients = new Set();
    this.diagnosticHistory = [];
    this.lastFailedUsername = '';
  }

  broadcast(payload) {
    const msg = `data: ${JSON.stringify(payload)}\n\n`;
    for (const res of this.sseClients) {
      try {
        res.write(msg);
      } catch (e) {
        this.sseClients.delete(res);
      }
    }
  }

  // Finds a sharer by @handle, numeric user id or secUid.
  findSharer(name) {
    const raw = normalizeTikTokHandle(name);
    const key = this.aliases.get(raw.toLowerCase());
    return this.sharers.get(key) || this.sharers.get(raw) || this.sharers.get(raw.toLowerCase()) || null;
  }

  recordDiagnostic(entry) {
    const item = {
      id: crypto.randomUUID(),
      timestamp: new Date().toISOString(),
      ...entry,
    };
    if (!entry.success && entry.username) {
      this.lastFailedUsername = entry.username;
    }
    this.diagnosticHistory.push(item);
    if (this.diagnosticHistory.length > 250) this.diagnosticHistory.shift();
    return item;
  }
}

const sessions = new Map();
function getSession(id) {
  if (!sessions.has(id)) sessions.set(id, new ClientSession(id));
  return sessions.get(id);
}

function isSharerBlacklisted(entry) {
  return [entry.uniqueId, entry.resolvedHandle, entry.userId].some((x) => x && ttBlacklist.has(x));
}

function broadcastGlobalBlacklist() {
  const list = ttBlacklist.all();
  for (const session of sessions.values()) {
    for (const entry of session.sharers.values()) {
      entry.blacklisted = isSharerBlacklisted(entry);
    }
    session.broadcast({ type: 'BLACKLIST', blacklist: list });
  }
}

// ============================================================================
// MULTI-IDC COOKIE BUILDER & PASSPORT AUTO-PROBER
// ============================================================================
let tiktokLib = null;
async function getTikTokLib() {
  if (!tiktokLib) tiktokLib = await import('tiktok-live-connector');
  return tiktokLib;
}

function singleFlight() {
  const inflight = new Map();
  return function run(key, fn) {
    const hit = inflight.get(key);
    if (hit) return hit;
    const p = Promise.resolve()
      .then(fn)
      .finally(() => inflight.delete(key));
    inflight.set(key, p);
    return p;
  };
}
const ttResolveFlight = singleFlight();

let nextTikwmSlotAt = 0;
async function acquireTikwmSlot() {
  const now = Date.now();
  const scheduled = Math.max(now, nextTikwmSlotAt);
  nextTikwmSlotAt = scheduled + CONFIG.tiktok.tikwmMinIntervalMs;
  const waitMs = scheduled - now;
  if (waitMs > 0) await delay(waitMs);
}

function formatCookieWithIdc(baseCookie, idc, csrfToken, callerUserId, msToken) {
  let c = baseCookie
    .replace(/;\s*tt-target-idc=[^;]*/gi, '')
    .replace(/;\s*store-idc=[^;]*/gi, '')
    .trim();

  if (callerUserId && !/uid_tt=/i.test(c)) {
    c += `; uid_tt=${callerUserId}; uid_tt_ss=${callerUserId}`;
  }
  c += `; tt-target-idc=${idc}; store-idc=${idc}`;
  if (!/tt_csrf_token=/i.test(c)) {
    c += `; tt_csrf_token=${csrfToken}; passport_csrf_token=${csrfToken}`;
  }
  if (msToken && !/msToken=/i.test(c)) {
    c += `; msToken=${msToken}`;
  }
  return c;
}

async function probePassportAcrossIdcs(baseCookie, explicitIdc) {
  const idcList = explicitIdc
    ? [explicitIdc, ...CONFIG.tiktok.candidateIdcs.filter((x) => x !== explicitIdc)]
    : CONFIG.tiktok.candidateIdcs;

  const probeResults = [];
  let lastErrorCode = null;
  let lastDescription = '';

  for (const idc of idcList) {
    const testCookie = `${baseCookie}; tt-target-idc=${idc}; store-idc=${idc}`;
    try {
      const pRes = await tiktokHttp.get(
        'https://www.tiktok.com/passport/web/account/info/?aid=1459&app_language=en&app_name=tiktok_web&device_platform=web_pc',
        {
          headers: {
            Cookie: testCookie,
            Referer: 'https://www.tiktok.com/',
          },
          timeout: 5500,
        }
      );

      const d = pRes.data?.data;
      const msg = pRes.data?.message;
      const errCode = d?.error_code ?? null;
      const desc = d?.description || '';
      const uid = toNumericIdString(d?.user_id_str || d?.user_id);

      probeResults.push({
        idc,
        httpStatus: pRes.status,
        message: msg,
        user_id_str: uid || null,
        username: d?.username || d?.screen_name || null,
        error_code: errCode,
        description: desc || null,
      });

      if (msg === 'success' && uid) {
        return {
          verified: true,
          winningIdc: idc,
          callerUserId: uid,
          callerSecUid: String(d?.sec_user_id || '').trim(),
          callerUsername: String(d?.username || d?.screen_name || '').trim(),
          errorCode: null,
          note: `Verified @${d?.username || 'account'} (uid=${uid}, idc=${idc})`,
          probeResults,
          setCookies: pRes.headers?.['set-cookie'] || [],
        };
      }

      lastErrorCode = errCode;
      lastDescription = desc;
    } catch (e) {
      probeResults.push({ idc, error: e.message });
    }
  }

  return {
    verified: false,
    winningIdc: explicitIdc || 'alisg',
    callerUserId: '',
    callerSecUid: '',
    callerUsername: '',
    errorCode: lastErrorCode,
    note:
      lastErrorCode === 13
        ? 'SESSION EXPIRED (TikTok Error 13: "session expired, please sign in again") — Your sessionid is expired or missing full browser cookies. Grab a fresh Cookie from DevTools!'
        : `Unverified session (${lastDescription || 'code ' + lastErrorCode})`,
    probeResults,
    setCookies: [],
  };
}

async function buildTikTokCookieHeader(rawInput) {
  let trimmed = String(rawInput ? rawInput : '').trim();
  // Strip accidental "Cookie:" prefix or surrounding quotes if user copied whole line from DevTools
  trimmed = trimmed.replace(/^cookie\s*:\s*/i, '').replace(/^["']|["']$/g, '').trim();

  if (!trimmed) {
    return {
      rawCookieInput: '',
      cookieHeader: '',
      ttCookieId: '',
      ttTargetIdc: 'alisg',
      csrfToken: '',
      msToken: '',
      callerUserId: '',
      callerSecUid: '',
      callerUsername: '',
      passportVerified: false,
      passportErrorCode: null,
      passportNote: 'Empty cookie',
      probeResults: [],
    };
  }

  let ttCookieId = '';
  let explicitIdc = '';
  let baseCookie = '';
  let csrfToken = '';
  let msToken = '';
  let callerUserId = '';

  if (trimmed.includes('=')) {
    const m =
      /sessionid=([^;\s]+)/i.exec(trimmed) ||
      /sessionid_ss=([^;\s]+)/i.exec(trimmed) ||
      /sid_tt=([^;\s]+)/i.exec(trimmed);
    ttCookieId = m ? m[1] : '';
    const idcMatch = /(?:tt-target-idc|store-idc)=([^;\s]+)/i.exec(trimmed);
    if (idcMatch) explicitIdc = idcMatch[1];
    const cm = /(?:tt_csrf_token|csrf_session_id|passport_csrf_token)=([^;\s]+)/i.exec(trimmed);
    if (cm) csrfToken = cm[1];
    const mm = /msToken=([^;\s]+)/i.exec(trimmed);
    if (mm) msToken = mm[1];
    const uidMatch = /uid_tt=([^;\s]+)/i.exec(trimmed);
    if (uidMatch) callerUserId = toNumericIdString(uidMatch[1]);
    baseCookie = trimmed;
  } else {
    ttCookieId = trimmed;
    baseCookie = `sessionid=${trimmed}; sessionid_ss=${trimmed}; sid_tt=${trimmed}`;
  }

  // Probe Passport across all TikTok Data Centers (alisg, maliva, eu-ttp2, useast2a, useast1a)
  const probe = await probePassportAcrossIdcs(baseCookie, explicitIdc);

  for (const sc of probe.setCookies || []) {
    const cMatch = /(?:tt_csrf_token|passport_csrf_token)=([^;]+)/i.exec(sc);
    if (cMatch && !csrfToken) csrfToken = cMatch[1];
    const mMatch = /msToken=([^;]+)/i.exec(sc);
    if (mMatch && !msToken) msToken = mMatch[1];
  }

  if (probe.callerUserId) callerUserId = probe.callerUserId;
  const ttTargetIdc = probe.winningIdc || explicitIdc || 'alisg';

  // Fetch /explore once if csrfToken or msToken still missing
  if (!csrfToken || !msToken) {
    try {
      const res = await tiktokHttp.get('https://www.tiktok.com/explore', {
        headers: { Cookie: `${baseCookie}; tt-target-idc=${ttTargetIdc}` },
        timeout: 5000,
      });
      for (const sc of res.headers?.['set-cookie'] || []) {
        const cMatch = /(?:tt_csrf_token|passport_csrf_token)=([^;]+)/i.exec(sc);
        if (cMatch && !csrfToken) csrfToken = cMatch[1];
        const mMatch = /msToken=([^;]+)/i.exec(sc);
        if (mMatch && !msToken) msToken = mMatch[1];
      }
    } catch (e) {}
  }

  if (!csrfToken) csrfToken = crypto.randomBytes(16).toString('hex');

  const cookieHeader = formatCookieWithIdc(baseCookie, ttTargetIdc, csrfToken, callerUserId, msToken);

  return {
    rawCookieInput: baseCookie,
    cookieHeader,
    ttCookieId,
    ttTargetIdc,
    csrfToken,
    msToken,
    callerUserId,
    callerSecUid: probe.callerSecUid,
    callerUsername: probe.callerUsername,
    passportVerified: probe.verified,
    passportErrorCode: probe.errorCode,
    passportNote: probe.note,
    probeResults: probe.probeResults,
  };
}

// ============================================================================
// PROFILE RESOLUTION (WEB REHYDRATION IS NOW LAYER 1 PRIMARY!)
// ============================================================================
// Different library versions name things differently, so look everywhere the text can live.
function getDisplayInfo(data) {
  const t = data?.common?.displayText || data?.displayText || {};
  const text = typeof t === 'object' ? t : {};
  return {
    key: String(text.key || text.displayType || data?.displayType || '').toLowerCase(),
    pattern: String(text.defaultPattern || data?.label || '').toLowerCase(),
    pieces: Array.isArray(text.pieces) ? text.pieces : [],
  };
}

// Returns 'share', 'follow' or 'unknown' for a WebcastSocialMessage.
function classifySocial(data) {
  if (!data || typeof data !== 'object') return 'unknown';
  const { key, pattern } = getDisplayInfo(data);
  const action = toNumericIdString(data.action);
  if (key.includes('share')) return 'share';
  if (key.includes('follow')) return 'follow';
  if (action === '3') return 'share';
  if (action === '1') return 'follow';
  if (/\bshared?\b/.test(pattern)) return 'share';
  if (/\bfollow/.test(pattern)) return 'follow';
  if (toNumericIdString(data.shareType)) return 'share';
  return 'unknown';
}

const HANDLE_RE = /^[a-z0-9_.]{2,30}$/i;
const DEFAULT_AVATAR = 'https://tr.rbxcdn.com/53eb9b17fe1432a809c73a13889b5006/150/150/AvatarHeadshot/Png';

function readUser(u) {
  if (!u || typeof u !== 'object') return null;
  const rawHandle = [u.uniqueId, u.displayId, u.username, u.unique_id, u.display_id]
    .map(normalizeTikTokHandle)
    .find(Boolean);
  const handleOk = Boolean(rawHandle) && HANDLE_RE.test(rawHandle);
  const sec = [u.secUid, u.sec_uid, u.secUserId].map((x) => String(x || '').trim()).find(isValidSecUid) || '';
  const follow = u.followInfo || null;
  return {
    handle: handleOk ? rawHandle : '',
    nickname: String(u.nickname || u.nickName || '').trim(),
    userId: [u.idStr, u.userId, u.id, u.user_id].map(toNumericIdString).find(Boolean) || '',
    secUid: sec,
    pfp:
      u.profilePictureUrl ||
      u.profilePicture?.urls?.[0] ||
      [u.avatarThumb, u.avatarMedium, u.avatarLarge].map((a) => a?.urlList?.[0] || a?.url?.[0]).find(Boolean) ||
      '',
    masked: Boolean(u.enigmaInfo?.isEnigmaMaskOn) || (Boolean(rawHandle) && !handleOk),
    isModerator: Boolean(u.userAttr?.isAdmin || u.userAttr?.isSuperAdmin || u.isModerator),
    followers: follow ? Number(follow.followerCount) || 0 : null,
    following: follow ? Number(follow.followingCount) || 0 : null,
    createTime: Number(toNumericIdString(u.createTime)) || 0,
  };
}

// Merges every copy of the user found in the packet, so one blank copy can't hide the person.
function extractShareUser(data) {
  const found = [
    data?.user,
    data?.userDetails,
    ...getDisplayInfo(data).pieces.map((p) => p?.userValue?.user),
    data,
  ]
    .map(readUser)
    .filter(Boolean);
  const anchorId = found.find((u) => u.userId)?.userId || '';
  const same = found.filter((u) => !u.userId || !anchorId || u.userId === anchorId);
  const pick = (k) => same.map((u) => u[k]).find((v) => v !== '' && v !== null && v !== undefined && v !== 0);

  const handle = pick('handle') || '';
  const userId = pick('userId') || '';
  const secUid = pick('secUid') || '';
  // TikTok sometimes leaves the @handle blank. The numeric id / secUid is enough to show and block them.
  const uniqueId = handle || userId || secUid;
  return {
    uniqueId,
    handleHidden: !handle,
    nickname: pick('nickname') || uniqueId,
    userId,
    secUid,
    profilePictureUrl: pick('pfp') || DEFAULT_AVATAR,
    masked: same.some((u) => u.masked),
    isModerator: same.some((u) => u.isModerator),
    followers: same.map((u) => u.followers).find((v) => v !== null) ?? null,
    following: same.map((u) => u.following).find((v) => v !== null) ?? null,
    createTime: pick('createTime') || 0,
  };
}

// 0-100 hint for how bot-like a sharer looks. Information only: it never decides a block by itself.
function scoreSharer(entry, sharesInLast10s) {
  const reasons = [];
  let score = 0;
  const add = (n, why) => {
    score += n;
    reasons.push(why);
  };
  if (/^user\d{6,}$/i.test(entry.uniqueId)) add(30, 'default username');
  if (entry.followers === 0 && entry.following === 0) add(20, 'no followers or following');
  if (entry.createTime > 0 && Date.now() / 1000 - entry.createTime < 14 * 86400) add(25, 'account under 14 days old');
  if (entry.profilePictureUrl === DEFAULT_AVATAR) add(10, 'no profile picture');
  if (entry.shareCount >= 10) add(35, `${entry.shareCount} shares`);
  else if (entry.shareCount >= 3) add(20, `${entry.shareCount} shares`);
  if (sharesInLast10s >= 15) add(20, 'arrived in a share burst');
  return { botScore: Math.min(100, score), botReasons: reasons };
}

async function resolveTikTokUserProfileDetailed(session, uniqueId, { bypassCache = false } = {}) {
  const clean = normalizeTikTokHandle(uniqueId).toLowerCase();
  const trace = {
    input: uniqueId,
    cleanHandle: clean,
    fromCache: false,
    layers: {},
    finalUserId: '',
    finalSecUid: '',
  };

  if (!clean || clean.length < 2) {
    trace.error = 'Username too short (< 2 chars)';
    return { userId: '', secUid: '', trace };
  }

  if (/^\d{15,20}$/.test(clean)) {
    trace.finalUserId = clean;
    trace.layers.numericInput = { ok: true, userId: clean };
    return { userId: clean, secUid: '', trace };
  }

  if (!bypassCache) {
    const cached = tiktokProfileCache.get(clean);
    if (cached && /^\d+$/.test(cached.userId) && isValidSecUid(cached.secUid)) {
      trace.fromCache = true;
      trace.finalUserId = cached.userId;
      trace.finalSecUid = cached.secUid;
      return { userId: cached.userId, secUid: cached.secUid, trace };
    }

    const v = session?.findSharer(clean);
    if (v && /^\d+$/.test(v.userId) && isValidSecUid(v.secUid)) {
      cacheTikTokProfile(clean, v.userId, v.secUid);
      trace.fromCache = true;
      trace.finalUserId = v.userId;
      trace.finalSecUid = v.secUid;
      return { userId: v.userId, secUid: v.secUid, trace };
    }
  }

  let foundUserId = '';
  let foundSecUid = '';

  // LAYER 1 (PRIMARY): TikTok @username HTML Rehydration JSON (64-bit safe, immune to TikWM 403)
  try {
    const l1Start = Date.now();
    const resHtml = await tiktokHttp.get(`https://www.tiktok.com/@${encodeURIComponent(clean)}`, {
      timeout: 6500,
      headers: {
        Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
      },
    });
    const html = typeof resHtml.data === 'string' ? resHtml.data : '';
    const scriptMatch = /<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>([\s\S]*?)<\/script>/i.exec(html);
    if (scriptMatch && scriptMatch[1]) {
      const jsonData = parseJsonSafe64(scriptMatch[1]);
      const userInfo = jsonData?.['__DEFAULT_SCOPE__']?.['webapp.user-detail']?.userInfo;
      const statusCode = jsonData?.['__DEFAULT_SCOPE__']?.['webapp.user-detail']?.statusCode;
      const userDetail = userInfo?.user;
      const uid = toNumericIdString(userDetail?.idStr || userDetail?.id);
      const sec = String(userDetail?.secUid || '').trim();
      trace.layers.L1_WebRehydration = {
        httpStatus: resHtml.status,
        webappStatusCode: statusCode,
        resolvedUniqueId: userDetail?.uniqueId || null,
        userId: uid || null,
        secUidPrefix: sec ? `${sec.slice(0, 18)}...` : null,
        elapsedMs: Date.now() - l1Start,
      };
      if (uid) foundUserId = uid;
      if (isValidSecUid(sec)) foundSecUid = sec;
    } else {
      trace.layers.L1_WebRehydration = {
        httpStatus: resHtml.status,
        note: 'No __UNIVERSAL_DATA_FOR_REHYDRATION__ script tag in HTML',
        htmlLength: html.length,
      };
    }
  } catch (e) {
    trace.layers.L1_WebRehydration = { error: e.message };
  }

  // LAYER 2: TikTok API-Live User Room Endpoint
  if (!foundUserId || !foundSecUid || bypassCache) {
    try {
      const l2Start = Date.now();
      const apiRes = await tiktokHttp.get(
        `https://www.tiktok.com/api-live/user/room/?aid=1988&uniqueId=${encodeURIComponent(clean)}&sourceType=54`,
        {
          timeout: 5500,
          headers: {
            Referer: `https://www.tiktok.com/@${encodeURIComponent(clean)}/live`,
          },
        }
      );
      const u = apiRes.data?.data?.user;
      const uid = toNumericIdString(u?.idStr || u?.id);
      const sec = String(u?.secUid || '').trim();
      trace.layers.L2_ApiLiveRoom = {
        httpStatus: apiRes.status,
        statusCode: apiRes.data?.statusCode ?? apiRes.data?.status_code,
        resolvedUniqueId: u?.uniqueId || null,
        userId: uid || null,
        secUidPrefix: sec ? `${sec.slice(0, 18)}...` : null,
        elapsedMs: Date.now() - l2Start,
      };
      if (uid && !foundUserId) foundUserId = uid;
      if (isValidSecUid(sec) && !foundSecUid) foundSecUid = sec;
    } catch (e) {
      trace.layers.L2_ApiLiveRoom = { error: e.message };
    }
  }

  // LAYER 3: TikWM Public User Info API (Fallback if Layer 1 & 2 miss)
  if (!foundUserId || !foundSecUid || bypassCache) {
    try {
      await acquireTikwmSlot();
      const twStart = Date.now();
      const twRes = await tiktokHttp.get(
        `https://www.tikwm.com/api/user/info?unique_id=${encodeURIComponent(clean)}`,
        { timeout: 6000, headers: { Accept: 'application/json' } }
      );
      const u = twRes.data?.data?.user;
      const uid = toNumericIdString(u?.id);
      const sec = String(u?.secUid || '').trim();
      trace.layers.L3_TikWM = {
        httpStatus: twRes.status,
        apiCode: twRes.data?.code,
        resolvedUniqueId: u?.uniqueId || null,
        userId: uid || null,
        secUidPrefix: sec ? `${sec.slice(0, 18)}...` : null,
        elapsedMs: Date.now() - twStart,
      };
      if (uid && !foundUserId) foundUserId = uid;
      if (isValidSecUid(sec) && !foundSecUid) foundSecUid = sec;
    } catch (e) {
      trace.layers.L3_TikWM = { error: e.message };
    }
  }

  trace.finalUserId = foundUserId;
  trace.finalSecUid = foundSecUid;

  if (foundUserId || foundSecUid) {
    cacheTikTokProfile(clean, foundUserId, foundSecUid);
  }

  return { userId: foundUserId, secUid: foundSecUid, trace };
}

async function resolveTikTokUserProfile(session, uniqueId) {
  const clean = normalizeTikTokHandle(uniqueId).toLowerCase();
  if (!clean || clean.length < 2) return { userId: '', secUid: '' };
  return ttResolveFlight(`tt-resolve:${clean}`, async () => {
    const res = await resolveLimiter(() =>
      resolveTikTokUserProfileDetailed(session, clean, { bypassCache: false })
    );
    return { userId: res.userId, secUid: res.secUid, trace: res.trace };
  });
}

// The old signer hook (webClient.webSigner.signTiktokUrl) no longer exists in the library, so requests
// were silently going out unsigned. This uses the current one. Your login cookie is NOT sent to the signer.
let signerWarned = false;
async function signTikTokUrlIfPossible(targetUrl, userAgent) {
  try {
    const lib = await getTikTokLib();
    const sign = lib.RouteConfig?.fetchWebcastSignatureFromProvider;
    if (!sign) throw new Error('this tiktok-live-connector version has no signer (update to 2.6.0)');
    const conn = new lib.TikTokLiveConnection('tiktok', {
      ...(CONFIG.eulerApiKey ? { apiKey: CONFIG.eulerApiKey } : {}),
    });
    const signed = await sign({
      url: targetUrl,
      method: 'POST',
      userAgent,
      apiClients: conn.apiClients,
      webClient: conn.webClient,
    });
    const out = signed?.response?.signedUrl;
    if (!out) throw new Error('signer returned no URL');
    return { url: out, userAgent: signed.response.userAgent || userAgent, signed: true };
  } catch (e) {
    if (!signerWarned) {
      signerWarned = true;
      log.warn(`URL signing unavailable, sending block requests unsigned: ${String(e.message).split('\n')[0]}`);
    }
    return { url: targetUrl, userAgent, signed: false };
  }
}

// ============================================================================
// MULTI-IDC & MULTI-VECTOR BLOCK ENGINE
// ============================================================================

function isTikTokBlockSuccess(httpStatus, data) {
  if (httpStatus !== 200 || !data || typeof data !== 'object') return false;
  if (data.status_code === 0 || data.statusCode === 0) return true;
  if (data.block_status === 1 || data.data?.block_status === 1) return true;
  return false;
}

async function executeBlockVectors(session, { cleanUsername, targetUserId, targetSecUid, stopOnFirstSuccess = true }) {
  const csrfToken = session.auth.csrfToken || crypto.randomBytes(16).toString('hex');
  const rawBaseCookie = session.auth.rawCookieInput || session.auth.cookieHeader;

  const makeHeadersForIdc = (idc) => ({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    Accept: 'application/json, text/plain, */*',
    'Content-Type': 'application/x-www-form-urlencoded',
    Origin: 'https://www.tiktok.com',
    Referer: `https://www.tiktok.com/@${cleanUsername}`,
    Cookie: formatCookieWithIdc(rawBaseCookie, idc, csrfToken, session.auth.callerUserId, session.auth.msToken),
    'x-secsdk-csrf-token': csrfToken,
    'tt-csrf-token': csrfToken,
    'x-tt-passport-csrf-token': csrfToken,
  });

  const baseWebParams = {
    WebIdLastTime: String(Math.floor(Date.now() / 1000)),
    aid: '1988',
    app_language: 'en',
    app_name: 'tiktok_web',
    browser_language: 'en-US',
    browser_name: 'Mozilla',
    browser_online: 'true',
    browser_platform: 'Win32',
    browser_version: '5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    channel: 'tiktok_web',
    cookie_enabled: 'true',
    device_id: '7350000000000000000',
    device_platform: 'web_pc',
    focus_state: 'true',
    from_page: 'user',
    history_len: '3',
    is_fullscreen: 'false',
    is_page_visible: 'true',
    os: 'windows',
    priority_region: 'GE',
    referer: `https://www.tiktok.com/@${cleanUsername}`,
    region: 'GE',
    screen_height: '1080',
    screen_width: '1920',
    tz_name: 'Asia/Tbilisi',
    webcast_language: 'en',
    ...(session.auth.msToken ? { msToken: session.auth.msToken } : {}),
  };

  const buildStandardUrlAndBody = () => {
    const q = new URLSearchParams({
      ...baseWebParams,
      blockType: '1',
      block_type: '1',
      source: '0',
      ...(targetSecUid ? { secUid: targetSecUid, sec_user_id: targetSecUid, target_sec_uid: targetSecUid } : {}),
      ...(targetUserId ? { userId: targetUserId, user_id: targetUserId, target_uid: targetUserId } : {}),
    });
    const body = new URLSearchParams({
      blockType: '1',
      block_type: '1',
      source: '0',
      ...(targetSecUid ? { secUid: targetSecUid, sec_user_id: targetSecUid } : {}),
      ...(targetUserId ? { userId: targetUserId, user_id: targetUserId } : {}),
    });
    return { url: `https://www.tiktok.com/api/user/block/?${q.toString()}`, body: body.toString() };
  };

  const primaryIdc = session.auth.ttTargetIdc || 'alisg';
  const vectors = [
    {
      name: `V1_WEB_${primaryIdc.toUpperCase()}`,
      description: `TikTok Web V1 Signed on primary IDC (${primaryIdc})`,
      run: async () => {
        const { url, body } = buildStandardUrlAndBody();
        const headers = makeHeadersForIdc(primaryIdc);
        const signed = await signTikTokUrlIfPossible(url, headers['User-Agent']);
        headers['User-Agent'] = signed.userAgent;
        return await tiktokHttp.post(signed.url, body, {
          headers,
          timeout: CONFIG.tiktok.blockTimeoutMs,
        });
      },
    },
    {
      name: 'V2_WEB_ALISG_CLUSTER',
      description: 'TikTok Web V1 on ALISG Global Data Center (store-idc=alisg)',
      skip: primaryIdc === 'alisg',
      run: async () => {
        const { url, body } = buildStandardUrlAndBody();
        return await tiktokHttp.post(url, body, {
          headers: makeHeadersForIdc('alisg'),
          timeout: CONFIG.tiktok.blockTimeoutMs,
        });
      },
    },
    {
      name: 'V3_WEB_MALIVA_CLUSTER',
      description: 'TikTok Web V1 on MALIVA Europe Data Center (store-idc=maliva)',
      skip: primaryIdc === 'maliva',
      run: async () => {
        const { url, body } = buildStandardUrlAndBody();
        return await tiktokHttp.post(url, body, {
          headers: makeHeadersForIdc('maliva'),
          timeout: CONFIG.tiktok.blockTimeoutMs,
        });
      },
    },
    {
      name: 'V4_WEB_EUTTP2_CLUSTER',
      description: 'TikTok Web V1 on EU-TTP2 Data Center (store-idc=eu-ttp2)',
      skip: primaryIdc === 'eu-ttp2',
      run: async () => {
        const { url, body } = buildStandardUrlAndBody();
        return await tiktokHttp.post(url, body, {
          headers: makeHeadersForIdc('eu-ttp2'),
          timeout: CONFIG.tiktok.blockTimeoutMs,
        });
      },
    },
  ];

  const vectorResults = [];

  for (const vec of vectors) {
    if (vec.skip) continue;
    const vStart = Date.now();
    try {
      const res = await vec.run();
      const ok = isTikTokBlockSuccess(res.status, res.data);
      const statusCode = res.data?.status_code ?? res.data?.statusCode ?? null;
      const statusMsg = res.data?.status_msg || res.data?.message || (ok ? 'OK' : `HTTP ${res.status}`);

      vectorResults.push({
        vector: vec.name,
        description: vec.description,
        httpStatus: res.status,
        success: ok,
        statusCode,
        statusMsg,
        rawResponse: res.data,
        elapsedMs: Date.now() - vStart,
      });

      if (ok && stopOnFirstSuccess) {
        return { blockedOnTikTok: true, winningVector: vec.name, vectorResults };
      }
    } catch (err) {
      vectorResults.push({
        vector: vec.name,
        description: vec.description,
        success: false,
        error: err.message,
        elapsedMs: Date.now() - vStart,
      });
    }
    await delay(180);
  }

  const anySuccess = vectorResults.find((v) => v.success);
  if (anySuccess) {
    return { blockedOnTikTok: true, winningVector: anySuccess.vector, vectorResults };
  }

  // Check if all vectors returned status_code=2 ("User ID Invalid") because the caller's session cookie is expired
  const allCode2 = vectorResults.length > 0 && vectorResults.every((v) => v.statusCode === 2);
  let humanDiagnosis = '';
  if (allCode2 && !session.auth.passportVerified) {
    humanDiagnosis =
      'YOUR TIKTOK COOKIE IS EXPIRED (TikTok Error 13: "session expired, please sign in again") -> Click "TikTok Account" and paste a fresh Cookie!';
  } else {
    humanDiagnosis = vectorResults
      .map((v) => `${v.vector}=${v.statusCode ?? 'ERR'}(${v.statusMsg || v.error || '?'})`)
      .join(' | ');
  }

  return {
    blockedOnTikTok: false,
    note: humanDiagnosis,
    vectorResults,
  };
}

async function blockTikTokUserOnAccount(session, userObj) {
  const startMs = Date.now();
  const cleanUsername = normalizeTikTokHandle(userObj?.resolvedHandle || userObj?.uniqueId);

  if (!cleanUsername || cleanUsername.length < 2) {
    return { blockedOnTikTok: false, note: 'Invalid handle (< 2 chars)' };
  }

  if (!session.auth.loggedIn || !session.auth.cookieHeader) {
    return { blockedOnTikTok: false, note: 'Not logged into TikTok Account' };
  }

  let targetUserId = toNumericIdString(userObj?.userId);
  let targetSecUid = isValidSecUid(userObj?.secUid) ? String(userObj.secUid).trim() : '';

  if (!targetSecUid || !targetUserId) {
    const resolved = await resolveTikTokUserProfile(session, cleanUsername);
    if (resolved.userId) targetUserId = resolved.userId;
    if (isValidSecUid(resolved.secUid)) targetSecUid = resolved.secUid;
  }

  if (!targetSecUid && !targetUserId) {
    const missNote = `Resolver could not find @${cleanUsername}`;
    session.recordDiagnostic({
      username: cleanUsername,
      userId: 'NONE',
      secUid: 'NONE',
      success: false,
      vector: 'RESOLVE_MISS',
      note: missNote,
      elapsedMs: Date.now() - startMs,
    });
    return { blockedOnTikTok: false, note: missNote };
  }

  const execRes = await executeBlockVectors(session, {
    cleanUsername,
    targetUserId,
    targetSecUid,
    stopOnFirstSuccess: true,
  });

  if (execRes.blockedOnTikTok) {
    session.recordDiagnostic({
      username: cleanUsername,
      userId: targetUserId || 'secUid',
      secUid: targetSecUid ? `${targetSecUid.slice(0, 14)}...` : 'none',
      success: true,
      vector: execRes.winningVector,
      note: 'BLOCKED',
      elapsedMs: Date.now() - startMs,
    });
    return { blockedOnTikTok: true };
  }

  session.recordDiagnostic({
    username: cleanUsername,
    userId: targetUserId || 'NONE',
    secUid: targetSecUid ? `${targetSecUid.slice(0, 14)}...` : 'NONE',
    success: false,
    vector: 'FAILED',
    note: execRes.note,
    vectorResults: execRes.vectorResults,
    elapsedMs: Date.now() - startMs,
  });

  return { blockedOnTikTok: false, note: execRes.note, ...classifyBlockFailure(session, execRes.vectorResults) };
}

// authExpired: stop everything, the cookie is dead. retryable: rate limit / network hiccup, try again.
function classifyBlockFailure(session, vectorResults = []) {
  const authExpired =
    vectorResults.length > 0 &&
    vectorResults.every(
      (v) =>
        v.statusCode === 8 ||
        /session expired|log ?in|sign in/i.test(String(v.statusMsg || '')) ||
        (v.statusCode === 2 && !session.auth.passportVerified)
    );
  const retryable =
    !authExpired &&
    vectorResults.some(
      (v) =>
        v.error ||
        v.httpStatus === 429 ||
        v.httpStatus >= 500 ||
        (v.httpStatus === 200 && v.statusCode === null) ||
        /too (fast|many|frequent)|rate|try again/i.test(String(v.statusMsg || ''))
    );
  return { authExpired, retryable };
}

// The one path every block goes through: shared concurrency limit, spacing, retries and bookkeeping.
async function blockWithRetry(session, entry) {
  let result = { blockedOnTikTok: false, note: 'Not attempted' };
  for (let attempt = 1; attempt <= CONFIG.tiktok.blockAttempts; attempt++) {
    result = await session.blockLimiter(async () => {
      if (session.blockPausedReason) {
        return { blockedOnTikTok: false, authExpired: true, note: session.blockPausedReason };
      }
      const r = await blockTikTokUserOnAccount(session, entry);
      if (r.authExpired) pauseBlocking(session, r.note);
      await delay(CONFIG.tiktok.blockStaggerMs);
      return r;
    });
    if (result.blockedOnTikTok) {
      const key = String(entry.uniqueId).toLowerCase();
      blockedLog.mark(session, key);
      entry.blockedOnTikTok = true;
      session.broadcast({ type: 'BLOCKED', uniqueId: entry.uniqueId });
      return result;
    }
    if (result.authExpired || !result.retryable || attempt === CONFIG.tiktok.blockAttempts) break;
    await delay(CONFIG.tiktok.blockRetryBaseMs * 2 ** (attempt - 1) + Math.random() * 500);
  }
  return result;
}

function pauseBlocking(session, reason) {
  if (session.blockPausedReason) return;
  session.blockPausedReason = `Blocking paused: TikTok login expired. Paste a fresh cookie. (${reason || 'auth error'})`;
  log.warn(session.blockPausedReason);
  session.broadcast({ type: 'BLOCK_PAUSED', reason: session.blockPausedReason });
}

function isProtected(session, entry) {
  const host = String(session.state.username || '').toLowerCase();
  const me = session.auth.callerUserId;
  return (
    entry.isModerator ||
    (me && entry.userId === me) ||
    [entry.uniqueId, entry.resolvedHandle].some((h) => h && h.toLowerCase() === host) ||
    [entry.uniqueId, entry.resolvedHandle, entry.userId].some((h) => h && ttWhitelist.has(h))
  );
}

// Decides whether a sharer should be auto-blocked now, and queues them if so.
function maybeAutoBlock(session, entry) {
  if (!session.auth.autoBlockSharers || isProtected(session, entry)) return;
  if (!entry.blacklisted && entry.shareCount < CONFIG.tiktok.autoBlockMinShares) return;
  const key = String(entry.uniqueId).toLowerCase();
  if (Date.now() - blockedLog.at(session, key) < CONFIG.tiktok.reblockCooldownMs) return;
  if (!entry.blacklisted) {
    ttBlacklist.add([entry.uniqueId]);
    entry.blacklisted = true;
    broadcastGlobalBlacklist();
  }
  if (!session.auth.loggedIn || entry.blockInFlight) return;
  session.autoQueue.set(key, entry);
  pumpAutoBlocks(session);
}

async function pumpAutoBlocks(session) {
  if (session.autoRunning) return;
  session.autoRunning = true;
  const lane = async () => {
    while (session.autoQueue.size > 0 && !session.blockPausedReason && session.auth.loggedIn) {
      const [key, entry] = session.autoQueue.entries().next().value;
      session.autoQueue.delete(key);
      entry.blockInFlight = true;
      try {
        const r = await blockWithRetry(session, entry);
        // Cookie died: keep the person queued so they are blocked after the next login.
        if (r.authExpired) session.autoQueue.set(key, entry);
      } catch (e) {
        log.warn(`Auto-block failed for @${entry.uniqueId}: ${e.message}`);
      } finally {
        entry.blockInFlight = false;
      }
    }
  };
  try {
    await Promise.all(Array.from({ length: CONFIG.tiktok.blockConcurrency }, lane));
  } finally {
    session.autoRunning = false;
  }
}

async function runParallelTikTokBlockBatch(session, usernames) {
  const cleanList = parseUsernameList(usernames);
  ttBlacklist.add(cleanList);
  broadcastGlobalBlacklist();

  let cursor = 0;
  let blockedOnTikTokCount = 0;
  let failedCount = 0;
  let lastNote = null;

  const worker = async (laneIdx) => {
    if (laneIdx > 0) await delay(laneIdx * CONFIG.tiktok.blockStaggerMs);
    while (cursor < cleanList.length) {
      const uname = cleanList[cursor++];
      if (!uname) continue;
      const existing = session.findSharer(uname) || { uniqueId: uname };
      existing.blacklisted = true;

      if (session.auth.loggedIn && session.auth.cookieHeader) {
        try {
          const result = await blockWithRetry(session, existing);
          if (result.blockedOnTikTok) blockedOnTikTokCount++;
          else {
            failedCount++;
            if (result.note) lastNote = result.note;
          }
        } catch (err) {
          failedCount++;
          lastNote = err.message;
        }
      } else {
        failedCount++;
        lastNote = 'TikTok cookie not connected';
      }
    }
  };

  await Promise.all(
    Array.from({ length: Math.min(CONFIG.tiktok.blockConcurrency, cleanList.length) }, (_, i) => worker(i))
  );
  return { totalBlacklisted: cleanList.length, blockedOnTikTokCount, failedCount, lastNote };
}

function recordTikTokSharer(session, data) {
  const stats = session.live?.stats;
  const parsed = extractShareUser(data);
  if (!parsed.uniqueId) {
    // Nothing to identify them by. Count it so it is visible in diagnostics instead of vanishing.
    if (stats) stats.unidentifiedShares++;
    return null;
  }
  const now = Date.now();
  if (stats) {
    stats.shares++;
    stats.lastShareAt = now;
    if (parsed.handleHidden) stats.hiddenHandleShares++;
    stats.recentShares.push(now);
    while (stats.recentShares.length && now - stats.recentShares[0] > 10000) stats.recentShares.shift();
  }
  if (parsed.userId && parsed.secUid) cacheTikTokProfile(parsed.uniqueId, parsed.userId, parsed.secUid);

  // Same person seen earlier with or without a handle = same row.
  let entry =
    session.findSharer(parsed.userId) || session.findSharer(parsed.secUid) || session.findSharer(parsed.uniqueId);
  const isNew = !entry;
  if (isNew) {
    entry = { uniqueId: parsed.uniqueId, shareCount: 0, firstSharedAt: now, blockedOnTikTok: false };
    if (session.sharers.size >= CONFIG.tiktok.maxSharers) {
      const oldest = session.sharers.keys().next().value;
      session.sharers.delete(oldest);
      for (const [a, k] of session.aliases) if (k === oldest) session.aliases.delete(a);
    }
    session.sharers.set(entry.uniqueId, entry);
  }
  entry.nickname = parsed.nickname !== parsed.uniqueId ? parsed.nickname : entry.nickname || parsed.nickname;
  entry.userId = parsed.userId || entry.userId || '';
  entry.secUid = parsed.secUid || entry.secUid || '';
  if (!parsed.handleHidden) entry.resolvedHandle = parsed.uniqueId;
  entry.handleHidden = !entry.resolvedHandle;
  if (isNew || parsed.profilePictureUrl !== DEFAULT_AVATAR) entry.profilePictureUrl = parsed.profilePictureUrl;
  entry.masked = parsed.masked;
  entry.isModerator = parsed.isModerator;
  entry.followers = parsed.followers ?? entry.followers ?? null;
  entry.following = parsed.following ?? entry.following ?? null;
  entry.createTime = parsed.createTime || entry.createTime || 0;
  entry.shareCount++;
  entry.lastSharedAt = new Date(now).toLocaleTimeString();
  entry.timestamp = now;
  entry.blacklisted = isSharerBlacklisted(entry);
  Object.assign(entry, scoreSharer(entry, stats ? stats.recentShares.length : 0));

  for (const alias of [entry.uniqueId, entry.resolvedHandle, entry.userId, entry.secUid]) {
    if (alias) session.aliases.set(alias.toLowerCase(), entry.uniqueId);
  }

  maybeAutoBlock(session, entry);
  if ((!entry.secUid || !entry.userId) && entry.resolvedHandle) {
    resolveTikTokUserProfile(session, entry.resolvedHandle)
      .then((r) => {
        if (r.userId && !entry.userId) entry.userId = r.userId;
        if (isValidSecUid(r.secUid) && !entry.secUid) entry.secUid = r.secUid;
      })
      .catch(() => {});
  }
  session.broadcast({ type: 'SHARE', user: entry, totalUnique: session.sharers.size });
  return entry;
}

// ============================================================================
// LIVE SUPERVISOR: connects, listens, notices dead connections, reconnects
// ============================================================================
const isOfflineError = (e) =>
  e?.constructor?.name === 'UserOfflineError' || /isn't online|not (currently )?live|is offline|LIVE has ended/i.test(e?.message || '');

function describeError(e) {
  const ex = e?.exception || e;
  return String(ex?.message || ex || 'unknown error').split('\n')[0].slice(0, 300);
}

class LiveSupervisor {
  constructor(session, username) {
    this.session = session;
    this.username = username;
    this.stopped = false;
    this.online = false; // true only while THIS supervisor's connection is up
    this.conn = null;
    this.attempt = 0;
    this.offlineChecks = 0;
    this.timer = null;
    this.seen = new Set(); // message ids already handled
    this.stats = {
      startedAt: Date.now(),
      connectedAt: null,
      lastMessageAt: null,
      lastShareAt: null,
      reconnects: 0,
      messages: {}, // type -> count
      social: { share: 0, follow: 0, unknown: 0 },
      shares: 0,
      hiddenHandleShares: 0,
      unidentifiedShares: 0,
      decodeErrors: 0,
      unknownSocial: [], // samples TikTok sent that we could not classify
      otherShareLike: {}, // other message types that mention sharing
      recentShares: [],
      tiktokShareCount: null,
      tiktokShareCountStart: null,
      lastError: null,
    };
    this.watchdog = setInterval(() => this.checkStalled(), Math.min(10000, CONFIG.tiktok.stallTimeoutMs / 2));
    this.poller = setInterval(async () => {
      await this.pollShareCount();
      // Say in the console what is going on, but only when the situation changes.
      const { verdict } = this.report();
      const kind = verdict.split(':')[0];
      if (!this.stopped && kind !== this.lastVerdictKind) {
        this.lastVerdictKind = kind;
        log.info(`[share check] ${verdict}`);
      }
    }, CONFIG.tiktok.shareCountPollMs);
    this.watchdog.unref?.();
    this.poller.unref?.();
  }

  setState(patch) {
    this.online = Boolean(patch.connected);
    if (this.session.live !== this) return;
    this.session.state = { connected: false, username: this.username, roomId: null, error: null, ...patch };
    this.session.broadcast({ type: 'STATUS', state: this.session.state });
  }

  // First connect: if it fails for any reason except "not live" or a rate limit, retry once without room info.
  async start() {
    this.setState({ connecting: true });
    try {
      return await this.open();
    } catch (e) {
      if (this.stopped || isOfflineError(e) || e?.retryAfter !== undefined) throw e;
      log.warn(`First connect failed (${describeError(e)}), retrying...`);
      this.skipRoomInfo = true;
      return this.open();
    }
  }

  async open() {
    const lib = await getTikTokLib();
    const Conn = lib.TikTokLiveConnection || lib.WebcastPushConnection;
    const auth = this.session.auth;
    const options = {
      processInitialData: true,
      enableExtendedGiftInfo: false,
      // Skipped once TikTok has refused it, because it would block every connection attempt.
      fetchRoomInfoOnConnect: !this.skipRoomInfo,
      ...(CONFIG.eulerApiKey ? { apiKey: CONFIG.eulerApiKey, signApiKey: CONFIG.eulerApiKey } : {}),
    };
    if (CONFIG.tiktok.authenticateWs && auth.passportVerified && auth.ttCookieId) {
      options.authenticateWs = true;
      options.session = {
        cookie: { type: 'cookie', value: { sessionId: auth.ttCookieId, ttTargetIdc: auth.ttTargetIdc || 'alisg' } },
      };
    }
    const conn = new Conn(this.username, options);
    this.conn = conn;
    this.session.connection = conn;
    this.attach(conn);

    let timer;
    try {
      const connect = async () => {
        // After "stream ended", make sure the host is really live again before rejoining.
        if (this.offlineChecks > 0 && conn.fetchIsLive && !(await conn.fetchIsLive())) {
          throw new Error(`@${this.username} is offline`);
        }
        return conn.connect();
      };
      const state = await Promise.race([
        connect(),
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error('Timed out connecting to TikTok')), CONFIG.tiktok.connectTimeoutMs);
        }),
      ]);
      if (this.stopped || this.conn !== conn) {
        this.dispose(conn);
        throw new Error('Connection was cancelled');
      }
      this.stats.connectedAt = Date.now();
      this.stats.lastMessageAt = Date.now();
      this.stats.lastError = null;
      this.setState({ connected: true, roomId: String(state?.roomId || 'live') });
      log.info(`[${this.session.username}] Connected to LIVE @${this.username}`);
      this.pollShareCount();
      return this.session.state;
    } catch (e) {
      this.stats.lastError = describeError(e);
      if (this.conn === conn) this.conn = null;
      this.dispose(conn);
      throw e;
    } finally {
      clearTimeout(timer);
    }
  }

  attach(conn) {
    const live = (fn) => (...args) => {
      if (this.conn !== conn || this.stopped) return;
      try {
        fn(...args);
      } catch (e) {
        log.warn(`Live event handler error: ${e.message}`);
      }
    };
    // Primary source: every decoded message, before the library sorts it into events.
    conn.on('decodedData', live((method, decoded) => {
      const type = typeof method === 'string' && method ? method : decoded?.type;
      this.onMessage(String(type || 'unknown'), decoded?.data || decoded);
    }));
    // Backup: the library's own events. Duplicates are removed by message id.
    for (const ev of ['share', 'social']) conn.on(ev, live((data) => this.onSocial(data, ev === 'share')));
    conn.on('websocketData', live(() => (this.stats.lastMessageAt = Date.now())));
    conn.on('streamEnd', live(() => this.onLost('Stream ended', { offline: true })));
    conn.on('disconnected', live((info) => {
      // Ignore the close that happens while connect() is still failing; open() reports that one.
      if (this.online) this.onLost(`Disconnected${info?.code ? ` (code ${info.code})` : ''}`);
    }));
    conn.on('error', (err) => {
      if (this.conn !== conn) return;
      const msg = describeError(err);
      if (/decod/i.test(`${err?.info || ''} ${msg}`)) this.stats.decodeErrors++;
      this.stats.lastError = msg;
      log.warn(`[${this.session.username}] Live error: ${msg}`);
    });
  }

  onMessage(type, data) {
    this.stats.lastMessageAt = Date.now();
    this.stats.messages[type] = (this.stats.messages[type] || 0) + 1;
    if (type === 'WebcastSocialMessage') return this.onSocial(data, false);
    if (getDisplayInfo(data).key.includes('share')) {
      // Not trusted enough to list or block anyone, but reported so a format change is easy to spot.
      const id = `${type}: ${getDisplayInfo(data).key}`.slice(0, 120);
      this.stats.otherShareLike[id] = (this.stats.otherShareLike[id] || 0) + 1;
    }
  }

  onSocial(data, knownShare) {
    if (!data || typeof data !== 'object') return;
    const msgId = toNumericIdString(data.common?.msgId || data.msgId);
    const dedupKey = msgId || data;
    if (this.seen.has(dedupKey)) return;
    this.seen.add(dedupKey);
    if (this.seen.size > 5000) this.seen.delete(this.seen.values().next().value);

    const kind = knownShare ? 'share' : classifySocial(data);
    this.stats.social[kind]++;
    if (kind === 'share') return recordTikTokSharer(this.session, data);
    if (kind === 'unknown' && this.stats.unknownSocial.length < 20) {
      const { key, pattern } = getDisplayInfo(data);
      this.stats.unknownSocial.push({ key, pattern, action: String(data.action ?? ''), shareType: String(data.shareType ?? '') });
    }
  }

  checkStalled() {
    if (this.stopped || !this.online || !this.conn) return;
    const silentMs = Date.now() - (this.stats.lastMessageAt || 0);
    if (silentMs > CONFIG.tiktok.stallTimeoutMs) {
      this.onLost(`No data from TikTok for ${Math.round(silentMs / 1000)}s`);
    }
  }

  onLost(reason, { offline = false } = {}) {
    if (this.stopped) return;
    const old = this.conn;
    this.conn = null;
    this.dispose(old);
    // Only a connection that held for a while resets the back-off, so a bad room can't cause a fast loop.
    if (Date.now() - this.stats.connectedAt > 60000) {
      this.attempt = 0;
      this.offlineChecks = 0;
    }
    this.scheduleReconnect(reason, offline);
  }

  scheduleReconnect(reason, offline, minDelay = 0) {
    if (this.stopped) return;
    if (offline && ++this.offlineChecks > CONFIG.tiktok.offlineRechecks) {
      log.info(`@${this.username} is no longer live.`);
      this.stopTimers();
      this.stopped = true;
      this.setState({ error: 'Stream ended' });
      return;
    }
    const steps = CONFIG.tiktok.reconnectDelaysMs;
    const wait = Math.max(minDelay, steps[Math.min(this.attempt, steps.length - 1)]);
    this.attempt++;
    this.setState({ error: `${reason} - reconnecting in ${Math.round(wait / 1000)}s`, reconnecting: true });
    clearTimeout(this.timer);
    this.timer = setTimeout(async () => {
      if (this.stopped) return;
      try {
        this.stats.reconnects++;
        await this.open();
      } catch (e) {
        if (this.stopped) return;
        this.scheduleReconnect(describeError(e), isOfflineError(e) || this.offlineChecks > 0, Number(e?.retryAfter) || 0);
      }
    }, wait);
  }

  // Compares TikTok's own share counter with what reached us. Best effort: TikTok may refuse it.
  async pollShareCount() {
    if (this.stopped || !this.online || !this.conn?.fetchRoomInfo || this.pollFails >= 3) return;
    try {
      const info = await this.conn.fetchRoomInfo();
      const n = Number((info?.data?.stats || info?.stats)?.share_count);
      if (!Number.isFinite(n)) throw new Error('no share_count');
      this.stats.tiktokShareCount = n;
      if (this.stats.tiktokShareCountStart === null) this.stats.tiktokShareCountStart = n - this.stats.shares;
    } catch (e) {
      this.pollFails = (this.pollFails || 0) + 1;
    }
  }

  dispose(conn) {
    if (!conn) return;
    conn.removeAllListeners?.();
    conn.on?.('error', () => {});
    Promise.resolve()
      .then(() => conn.disconnect())
      .catch(() => {});
  }

  stopTimers() {
    clearInterval(this.watchdog);
    clearInterval(this.poller);
    clearTimeout(this.timer);
  }

  stop() {
    this.stopped = true;
    this.stopTimers();
    const old = this.conn;
    this.conn = null;
    this.dispose(old);
  }

  // Plain-language answer to "why am I not seeing sharers?"
  report() {
    const s = this.stats;
    const st = this.session.state;
    const total = Object.values(s.messages).reduce((a, b) => a + b, 0);
    const counted = s.tiktokShareCount !== null ? Math.max(0, s.tiktokShareCount - s.tiktokShareCountStart) : null;
    let verdict;
    if (!st.connected) verdict = `NOT CONNECTED: ${st.error || 'not started'}`;
    else if (total === 0) verdict = 'CONNECTED BUT NO DATA: TikTok is not sending any messages yet.';
    else if (s.unidentifiedShares > 0 && s.shares === 0)
      verdict = 'SHARES ARRIVE WITHOUT ANY USER INFO: TikTok is hiding who shared, so they cannot be listed or blocked.';
    else if (s.shares > 0 && counted !== null && counted > s.shares * 2 + 10)
      verdict = `PARTIAL: TikTok counted about ${counted} shares but only sent ${s.shares} to this script.`;
    else if (s.shares > 0) verdict = `WORKING: ${s.shares} shares received.`;
    else if (s.social.unknown > 0 || Object.keys(s.otherShareLike).length > 0)
      verdict = 'POSSIBLE NEW FORMAT: TikTok sent share-like messages this script does not recognise. See unknownSocial / otherShareLike.';
    else if (counted !== null && counted > 0)
      verdict = `HIDDEN BY TIKTOK: TikTok counted about ${counted} shares but sent no share messages, so there is no user to show.`;
    else verdict = `CONNECTED: ${total} messages received, no shares among them so far.`;
    const { recentShares, ...rest } = s;
    return { verdict, totalMessages: total, sharesInLast10s: recentShares.length, countedByTikTok: counted, ...rest };
  }
}

// ============================================================================
// EXPRESS APP & ROUTES
// ============================================================================

const app = express();
app.disable('x-powered-by');
app.use(cors({ origin: CONFIG.corsOrigin }));
app.use(express.json({ limit: '4mb' }));

app.get('/', (req, res) => {
  const htmlPath = path.join(__dirname, 'index.html');
  if (fs.existsSync(htmlPath)) return res.sendFile(htmlPath);
  res.status(200).json({ ok: true, service: 'nexus-tiktok-engine' });
});

app.use((req, res, next) => {
  if (!req.path.startsWith('/api/tiktok')) return next();
  const sessionId = req.headers['x-session-id'] || req.query.sessionId;
  if (!sessionId) return res.status(401).json({ error: 'Missing x-session-id header.' });

  req.sessionId = sessionId;
  req.session = getSession(sessionId);
  req.session.username = req.headers['x-username'] || req.query.username || 'Operator';
  next();
});

const asyncRoute = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    uptimeSec: Math.round(process.uptime()),
    activeSessions: sessions.size,
    globalBlacklisted: ttBlacklist.all().length,
    cachedProfiles: tiktokProfileCache.size,
  });
});

app.get('/api/tiktok/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders?.();

  req.session.sseClients.add(res);

  res.write(
    `data: ${JSON.stringify({
      type: 'INIT',
      state: req.session.state,
      auth: {
        loggedIn: req.session.auth.loggedIn,
        accountName: req.session.auth.accountName,
        autoBlockSharers: req.session.auth.autoBlockSharers,
        passportVerified: req.session.auth.passportVerified,
        passportErrorCode: req.session.auth.passportErrorCode,
        passportNote: req.session.auth.passportNote,
        callerUserId: req.session.auth.callerUserId,
      },
      sharers: Array.from(req.session.sharers.values()),
      blacklist: ttBlacklist.all(),
      blockPausedReason: req.session.blockPausedReason,
    })}\n\n`
  );

  const keepAlive = setInterval(() => {
    try {
      res.write(': ping\n\n');
    } catch (e) {}
  }, 15000);
  req.on('close', () => {
    clearInterval(keepAlive);
    req.session.sseClients.delete(res);
  });
});

app.post(
  '/api/tiktok/login',
  asyncRoute(async (req, res) => {
    const { cookie, accountName } = req.body || {};
    const parsed = await buildTikTokCookieHeader(cookie);
    if (!parsed.cookieHeader) {
      return res.status(400).json({ error: 'Please paste your TikTok Cookie or sessionid.' });
    }

    req.session.auth.loggedIn = true;
    req.session.auth.rawCookieInput = parsed.rawCookieInput;
    req.session.auth.cookieHeader = parsed.cookieHeader;
    req.session.auth.ttCookieId = parsed.ttCookieId;
    req.session.auth.ttTargetIdc = parsed.ttTargetIdc || 'alisg';
    req.session.auth.csrfToken = parsed.csrfToken;
    req.session.auth.msToken = parsed.msToken;
    req.session.auth.callerUserId = parsed.callerUserId;
    req.session.auth.callerSecUid = parsed.callerSecUid;
    req.session.auth.passportVerified = parsed.passportVerified;
    req.session.auth.passportErrorCode = parsed.passportErrorCode;
    req.session.auth.passportNote = parsed.passportNote;
    req.session.auth.accountName =
      parsed.callerUsername || normalizeTikTokHandle(accountName) || 'TikTok Account';

    const payload = {
      loggedIn: true,
      accountName: req.session.auth.accountName,
      autoBlockSharers: req.session.auth.autoBlockSharers,
      passportVerified: req.session.auth.passportVerified,
      passportErrorCode: req.session.auth.passportErrorCode,
      passportNote: req.session.auth.passportNote,
      callerUserId: req.session.auth.callerUserId,
      ttTargetIdc: req.session.auth.ttTargetIdc,
    };
    req.session.broadcast({ type: 'AUTH', auth: payload });
    // A fresh cookie un-pauses blocking and works through anyone still waiting.
    req.session.blockPausedReason = null;
    pumpAutoBlocks(req.session);
    res.json({ success: true, auth: payload });
  })
);

app.post('/api/tiktok/logout', (req, res) => {
  req.session.auth = {
    loggedIn: false,
    rawCookieInput: '',
    cookieHeader: '',
    ttCookieId: '',
    ttTargetIdc: 'alisg',
    csrfToken: '',
    msToken: '',
    callerUserId: '',
    callerSecUid: '',
    passportVerified: false,
    passportErrorCode: null,
    passportNote: 'Logged out',
    accountName: '',
    autoBlockSharers: false,
  };
  req.session.autoQueue.clear();
  req.session.blockPausedReason = null;
  req.session.broadcast({ type: 'AUTH', auth: req.session.auth });
  res.json({ success: true });
});

app.post('/api/tiktok/auto-block', (req, res) => {
  req.session.auth.autoBlockSharers = Boolean(req.body?.enabled);
  req.session.broadcast({
    type: 'AUTH',
    auth: {
      loggedIn: req.session.auth.loggedIn,
      accountName: req.session.auth.accountName,
      autoBlockSharers: req.session.auth.autoBlockSharers,
      passportVerified: req.session.auth.passportVerified,
      passportErrorCode: req.session.auth.passportErrorCode,
      passportNote: req.session.auth.passportNote,
    },
  });
  // Also catch everyone who already shared before auto-block was switched on.
  for (const entry of req.session.sharers.values()) maybeAutoBlock(req.session, entry);
  res.json({
    success: true,
    autoBlockSharers: req.session.auth.autoBlockSharers,
    minShares: CONFIG.tiktok.autoBlockMinShares,
    queued: req.session.autoQueue.size,
  });
});

app.get('/api/tiktok/blacklist', (req, res) => {
  const list = ttBlacklist.all();
  res.json({ usernames: list, text: list.join('\n') });
});

app.post('/api/tiktok/blacklist/save', (req, res) => {
  const { text, usernames } = req.body || {};
  const total = ttBlacklist.replaceAll(usernames ? usernames : text);
  broadcastGlobalBlacklist();
  const allList = ttBlacklist.all();
  res.json({ success: true, total, usernames: allList });
});

app.post('/api/tiktok/blacklist/clear', (req, res) => {
  ttBlacklist.clear();
  broadcastGlobalBlacklist();
  res.json({ success: true, total: 0, usernames: [] });
});

app.get('/api/tiktok/whitelist', (req, res) => {
  const list = ttWhitelist.all();
  res.json({ usernames: list, text: list.join('\n') });
});

app.post('/api/tiktok/whitelist/save', (req, res) => {
  const { text, usernames } = req.body || {};
  const total = ttWhitelist.replaceAll(usernames ? usernames : text);
  res.json({ success: true, total, usernames: ttWhitelist.all() });
});

app.post(
  '/api/tiktok/scan',
  asyncRoute(async (req, res) => {
    const rawTarget = req.body?.username || req.session.lastFailedUsername || '';
    const cleanTarget = normalizeTikTokHandle(rawTarget).toLowerCase();

    const baseCookie = req.session.auth.rawCookieInput || req.session.auth.cookieHeader;
    const idcProbe = baseCookie
      ? await probePassportAcrossIdcs(baseCookie, req.session.auth.ttTargetIdc)
      : null;

    if (idcProbe?.verified) {
      req.session.auth.passportVerified = true;
      req.session.auth.callerUserId = idcProbe.callerUserId;
      req.session.auth.ttTargetIdc = idcProbe.winningIdc;
      req.session.auth.passportNote = idcProbe.note;
      req.session.blockPausedReason = null;
      pumpAutoBlocks(req.session);
    }

    const rootCauseDiagnosis = !req.session.auth.cookieHeader
      ? 'NO COOKIE SAVED: Click "TikTok Account" and paste your TikTok Cookie.'
      : !idcProbe?.verified
        ? 'ROOT CAUSE FOUND: Your TikTok Cookie is EXPIRED or INVALID (TikTok Passport returned error_code=13 "session expired, please sign in again" across all 5 global data centers). Because your session is logged out, TikTok sees your caller User ID as 0 and returns "User ID Invalid" when you try to block anyone. SOLUTION: Log into tiktok.com on your browser, open DevTools (F12) -> Application -> Cookies -> https://www.tiktok.com, copy a fresh sessionid (or full Cookie header from Network tab), and save it in "TikTok Account".'
        : 'COOKIE VERIFIED OK: Your TikTok session is active and authenticated.';

    const cookieSummary = {
      rootCauseDiagnosis,
      passportVerified: Boolean(idcProbe?.verified),
      callerUserId: idcProbe?.callerUserId || req.session.auth.callerUserId || null,
      callerUsername: idcProbe?.callerUsername || null,
      winningIdc: idcProbe?.winningIdc || req.session.auth.ttTargetIdc,
      idcProbeResults: idcProbe?.probeResults || [],
    };

    if (!cleanTarget) {
      return res.json({
        scannedAt: new Date().toISOString(),
        cookieSummary,
        note: 'Enter a target @username and click Run Deep Scan to also test profile resolution and blocking.',
      });
    }

    const resolved = await resolveTikTokUserProfileDetailed(req.session, cleanTarget, {
      bypassCache: true,
    });

    let blockTest = null;
    if (!req.session.auth.loggedIn || !req.session.auth.cookieHeader) {
      blockTest = { skipped: true, reason: 'Not logged into TikTok Account (Cookie missing)' };
    } else if (!resolved.userId && !resolved.secUid) {
      blockTest = {
        skipped: true,
        reason: `All 3 Resolver Layers returned empty userId & secUid for @${cleanTarget}`,
      };
    } else {
      blockTest = await executeBlockVectors(req.session, {
        cleanUsername: cleanTarget,
        targetUserId: resolved.userId,
        targetSecUid: resolved.secUid,
        stopOnFirstSuccess: false,
      });
    }

    res.json({
      scannedAt: new Date().toISOString(),
      targetUsername: cleanTarget,
      cookieSummary,
      resolverReport: resolved.trace,
      blockTest,
    });
  })
);

app.post(
  '/api/tiktok/block',
  asyncRoute(async (req, res) => {
    const list = parseUsernameList(req.body?.usernames);
    if (list.length === 0) return res.status(400).json({ error: 'No valid usernames provided.' });
    const batchRes = await runParallelTikTokBlockBatch(req.session, list);
    res.json({
      success: true,
      totalBlacklisted: batchRes.totalBlacklisted,
      blockedOnTikTokCount: batchRes.blockedOnTikTokCount,
      failedCount: batchRes.failedCount,
      loggedIn: req.session.auth.loggedIn,
      note: batchRes.lastNote,
      blacklist: ttBlacklist.all(),
    });
  })
);

app.post(
  '/api/tiktok/jobs/block',
  asyncRoute(async (req, res) => {
    const list = parseUsernameList(req.body?.usernames);
    if (list.length === 0) {
      return res.status(400).json({ error: 'No valid usernames provided to block.' });
    }
    if (!req.session.auth.loggedIn || !req.session.auth.cookieHeader) {
      return res.status(400).json({
        error: 'TikTok cookie missing — click TikTok Account and save your cookie first.',
      });
    }

    ttBlacklist.add(list);
    broadcastGlobalBlacklist();

    const jobId = crypto.randomUUID();
    const jobObj = {
      id: jobId,
      status: 'running',
      total: list.length,
      processed: 0,
      blockedOnTikTokCount: 0,
      failedCount: 0,
      currentUsername: null,
      lastNote: null,
      startedAt: Date.now(),
      finishedAt: null,
      cancelRequested: false,
    };
    req.session.jobs.set(jobId, jobObj);

    (async () => {
      let cursor = 0;
      const worker = async (laneIdx) => {
        if (laneIdx > 0) await delay(laneIdx * CONFIG.tiktok.blockStaggerMs);
        while (cursor < list.length) {
          if (jobObj.cancelRequested) {
            jobObj.status = 'cancelled';
            return;
          }
          const uname = list[cursor++];
          if (!uname) continue;
          jobObj.currentUsername = uname;
          const existing = req.session.findSharer(uname) || { uniqueId: uname };
          existing.blacklisted = true;

          try {
            const result = await blockWithRetry(req.session, existing);
            if (result.blockedOnTikTok) jobObj.blockedOnTikTokCount++;
            else {
              jobObj.failedCount++;
              if (result.note) jobObj.lastNote = result.note;
              if (result.authExpired) {
                // Dead cookie: stop now instead of failing through the whole list.
                jobObj.status = 'aborted';
                cursor = list.length;
              }
            }
          } catch (err) {
            jobObj.failedCount++;
            jobObj.lastNote = err.message;
          }
          jobObj.processed++;
        }
      };

      await Promise.all(
        Array.from({ length: Math.min(CONFIG.tiktok.blockConcurrency, list.length) }, (_, i) => worker(i))
      );
      if (jobObj.status === 'running') jobObj.status = 'done';
      jobObj.currentUsername = null;
      jobObj.finishedAt = Date.now();
    })().catch((err) => {
      jobObj.status = 'aborted';
      jobObj.lastNote = err.message;
      jobObj.finishedAt = Date.now();
    });

    res.status(202).json(jobObj);
  })
);

app.get('/api/tiktok/jobs/:id', (req, res) => {
  const job = req.session.jobs.get(req.params.id);
  if (!job) return res.status(404).json({ error: 'No such TikTok job.' });
  res.json(job);
});

app.delete('/api/tiktok/jobs/:id', (req, res) => {
  const job = req.session.jobs.get(req.params.id);
  if (!job || job.status !== 'running') return res.status(404).json({ error: 'No active TikTok job.' });
  job.cancelRequested = true;
  res.json({ success: true });
});

app.get('/api/tiktok/diagnostics', (req, res) => {
  res.json({
    auth: {
      loggedIn: req.session.auth.loggedIn,
      accountName: req.session.auth.accountName,
      hasCookieId: Boolean(req.session.auth.ttCookieId),
      passportVerified: req.session.auth.passportVerified,
      passportErrorCode: req.session.auth.passportErrorCode,
      passportNote: req.session.auth.passportNote,
      callerUserId: req.session.auth.callerUserId,
      ttTargetIdc: req.session.auth.ttTargetIdc,
    },
    live: req.session.live ? req.session.live.report() : { verdict: 'NOT CONNECTED: no LIVE selected' },
    state: req.session.state,
    autoBlock: {
      enabled: req.session.auth.autoBlockSharers,
      minShares: CONFIG.tiktok.autoBlockMinShares,
      waiting: req.session.autoQueue.size,
      pausedReason: req.session.blockPausedReason,
    },
    libraryVersion: libraryVersion(),
    lastFailedUsername: req.session.lastFailedUsername || '',
    cachedProfilesCount: tiktokProfileCache.size,
    recentAttempts: req.session.diagnosticHistory.slice().reverse(),
  });
});

app.post(
  '/api/tiktok/connect',
  asyncRoute(async (req, res) => {
    const rawUsername = normalizeTikTokHandle(req.body?.username);
    if (!rawUsername) return res.status(400).json({ error: 'TikTok username is required.' });

    req.session.live?.stop();
    const live = new LiveSupervisor(req.session, rawUsername);
    req.session.live = live;
    try {
      const state = await live.start();
      res.json({ success: true, state });
    } catch (err) {
      const message = describeError(err);
      live.stop();
      live.setState({ error: message });
      res.status(400).json({ error: message });
    }
  })
);

app.post(
  '/api/tiktok/disconnect',
  asyncRoute(async (req, res) => {
    req.session.live?.stop();
    req.session.connection = null;
    req.session.state = { connected: false, username: null, roomId: null, error: null };
    req.session.broadcast({ type: 'STATUS', state: req.session.state });
    res.json({ success: true, state: req.session.state });
  })
);

app.post('/api/tiktok/clear', (req, res) => {
  req.session.sharers.clear();
  req.session.aliases.clear();
  req.session.broadcast({ type: 'CLEAR' });
  res.json({ success: true });
});

app.get('/api/tiktok/sharers', (req, res) => {
  res.json({
    state: req.session.state,
    auth: {
      loggedIn: req.session.auth.loggedIn,
      accountName: req.session.auth.accountName,
      autoBlockSharers: req.session.auth.autoBlockSharers,
      passportVerified: req.session.auth.passportVerified,
      passportErrorCode: req.session.auth.passportErrorCode,
      passportNote: req.session.auth.passportNote,
      callerUserId: req.session.auth.callerUserId,
    },
    sharers: Array.from(req.session.sharers.values()),
    blacklist: ttBlacklist.all(),
  });
});

app.use((err, req, res, _next) => {
  log.error(`500: ${err.message}`);
  res.status(500).json({ error: err.message, kind: 'UNKNOWN' });
});

function libraryVersion() {
  try {
    return require('tiktok-live-connector/package.json').version;
  } catch (e) {
    return tiktokLib?.VERSION || 'unknown';
  }
}

const server = app.listen(CONFIG.port, () => {
  const v = libraryVersion();
  log.info(`Nexus TikTok Engine active on port ${CONFIG.port} (tiktok-live-connector ${v})`);
  const [maj, min] = v.split('.').map(Number);
  if (maj < 2 || (maj === 2 && min < 6)) {
    log.warn('tiktok-live-connector is outdated and misses some shares. Run: npm install tiktok-live-connector@2.6.0');
  }
});

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, () => server.close(() => process.exit(0)));
}
