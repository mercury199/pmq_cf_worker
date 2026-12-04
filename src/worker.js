// PMQ page-view capture Worker -> BigQuery
//
// Captures the same variables as the PMQ_TrackingData cookie script (UTMs, click IDs,
// classified ad source, first touch, location, device, landing path, tracking number)
// on every HTML page load, and streams one row per page view into BigQuery.
//
// Location comes from Cloudflare's own request.cf data (no ipapi.co call, no IP stored).
// The Worker also creates the Wicked_ID and stores it in the WKID_COOKIE cookie, so every row
// can be joined to the Salesforce Lead's WT ID. The Freshpaint device ID (fp_impression_device_id
// cookie) is sent alongside it as fp_device_id. A visitor who already has WKID_COOKIE keeps
// that value. A new Wicked_ID = (date/time digits + IP digits) x WKID_SECRET, written as a
// lowercase hexadecimal string (see makeWickedId). The IP itself is never stored or sent as a
// separate field, but it CAN be recovered from the ID by anyone who knows WKID_SECRET.
//
// Destinations (configure either or both; each runs independently):
//   BigQuery:  GCP_PROJECT_ID, BQ_DATASET, BQ_TABLE, GCP_SA_EMAIL   (vars)
//              GCP_SA_PRIVATE_KEY                                   (secret: the service account's private_key PEM)
//   Forward:   FORWARD_URL      (var: every row is POSTed there as JSON)
//              FORWARD_SECRET   (optional secret: sent as the X-PMQ-Secret header)
// Optional:
//   DEBUG = "1"   -> logs each row to `wrangler tail`
//
// Nothing here ever blocks or breaks the page: all BigQuery work runs in ctx.waitUntil,
// and passThroughOnException serves the origin untouched if anything throws.

const WORKER_VERSION = '2026-12-04.2';

// ---- Same rules as the patched cookie script --------------------------------------
const ALLOWED_PARAMS = [
  'utm_source', 'utm_medium', 'utm_campaign', 'utm_term', 'utm_content', 'utm_id',
  'gclid', 'gbraid', 'wbraid', 'dclid', 'fbclid', 'msclkid', 'ttclid', 'li_fat_id'
];
const CLICK_ID_SOURCE = {
  gclid: 'google', gbraid: 'google', wbraid: 'google', dclid: 'google',
  fbclid: 'meta', msclkid: 'bing', ttclid: 'tiktok', li_fat_id: 'linkedin'
};
const SOURCE_ALIASES = {
  google: 'google', adwords: 'google', googleads: 'google',
  facebook: 'meta', fb: 'meta', ig: 'meta', instagram: 'meta', meta: 'meta',
  bing: 'bing', microsoft: 'bing', msads: 'bing'
};
const AD_PHONE_NUMBERS = { google: '1-833-554-4610', meta: '1-833-554-4611', bing: '1-833-554-4612' };
const MAX_VALUE_LEN = 200;
const TRACKING_COOKIE = 'PMQ_TrackingData';

// Market names match Marchex AdvertiserName so calls and page views join on market.
const MARKETS = {
  'atlanticmensclinic.com': 'Atlantic Mens',
  'heartlandmenshealth.com': 'Heartland',
  'northeastmenshealth.com': 'North East Mens',
  'rockymountainmensclinic.com': 'Rocky Mountain Mens',
  'tristatemenshealth.com': 'Tri State'
};

// ---- Wicked_ID ---------------------------------------------------------------------
const WKID_COOKIE = 'WKID_COOKIE';
const WKID_MAX_AGE = 60 * 60 * 24 * 90;     // 90 days; align with the offline-conversion window
// Lowercase hex, up to 128 characters. Older all-digit IDs (from the previous formula) also match,
// so returning visitors keep the Wicked_ID they already have.
const WKID_RE = /^[0-9a-f]{1,128}$/;
// Server-set, so Safari's 7-day cap on script-set cookies does not apply. Not HttpOnly, so
// GTM / form scripts can read it into a hidden field. Set to true to hide it from page scripts.
const WKID_HTTP_ONLY = false;

// ---- Session (entrance) detection ------------------------------------------------------
// A row is sent only when a session starts, using Google Analytics' rules:
//   new_visitor  - no Wicked ID yet (first ever visit, or cookie cleared/expired)
//   new_session  - Wicked ID exists, but no page view for SESSION_TIMEOUT_MIN minutes
//   new_campaign - mid-session arrival with DIFFERENT ad params (e.g. clicked a second ad)
// Reloading the same ad URL does not count as a new campaign (fingerprint check).
// One extra row type, so the Freshpaint ID is not lost for new visitors:
//   fp_id_update - the Freshpaint device ID appeared (or changed) mid-session. Freshpaint sets its
//                  cookie from the browser AFTER the first page loads, so the visitor's first row
//                  usually has no Freshpaint ID; this row carries it, same Wicked_ID and session_id.
const SES_COOKIE = '__Host-pmq_ses';        // value: <session uuid>.<campaign fingerprint>.<freshpaint id hash>
const SES_RE = /^([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})\.([0-9a-z]{0,13})(?:\.([0-9a-z]{0,13}))?$/;

// ---- Freshpaint IDs ------------------------------------------------------------------
// Two places Freshpaint keeps its IDs:
//  1. fp_impression_device_id: set by Freshpaint's own subdomain (wickedfresh.<site>) as a
//     HOST-ONLY, HttpOnly cookie, so browsers do NOT send it to the main site. Kept here in
//     case Freshpaint ever scopes it to the whole domain.
//  2. mp_<id>_perfalytics: Freshpaint's browser cookie (Freshpaint was "Perfalytics"; its JS
//     SDK keeps a Mixpanel-style JSON cookie) on the MAIN site, so the Worker receives it.
//     It holds distinct_id and $device_id. This is the source that actually reaches us.
const FP_COOKIE = 'fp_impression_device_id';
const FP_JS_COOKIE_RE = /^mp_.+_perfalytics$/;
const FP_MAX_LEN = 200;
const DEFAULT_SESSION_TIMEOUT_MIN = 30;

const BOT_UA =/bot|crawl|spider|slurp|facebookexternalhit|embedly|preview|lighthouse|pagespeed|headless|uptime|monitor|curl|wget|python-requests/i;
const SKIP_PATH = /^\/(wp-admin|wp-json|wp-login\.php|wp-cron\.php|xmlrpc\.php|feed)\b/;

export default {
  async fetch(request, env, ctx) {
    ctx.passThroughOnException();

    const debug = env.DEBUG === '1';
    // DEBUG only: https://<site>/__pmq-debug shows what the Worker sees for YOUR browser and writes
    // one test row (entry_reason = 'debug_test') to BigQuery / FORWARD_URL, reporting the replies.
    if (debug && new URL(request.url).pathname === '/__pmq-debug') return diagnostics(request, env);
    const skip = isTrackablePageLoad(request);
    if (skip) {
      const res = await fetch(request);
      return debug ? withDebug(res, `skipped: ${skip}`) : res;
    }

    const url = new URL(request.url);
    const cookies = parseCookies(request.headers.get('Cookie'));
    const cf = request.cf || {};
    // Same location policy as the cookie script: US only, California excluded. TBC with counsel.
    const geoAllowed = cf.country === 'US' && (cf.regionCode || '').toUpperCase() !== 'CA';

    // Chrome loads likely pages ahead of time (typing in the address bar, likely search results)
    // with Sec-Purpose: prefetch / prefetch;prerender. It KEEPS cookies from that response and
    // then shows the preloaded page WITHOUT another request, so these must be treated as visits.
    const speculation = request.headers.get('Sec-Purpose') || request.headers.get('Purpose') || '';
    const isSpeculative = /prefetch|prerender/i.test(speculation);

    const res = await fetch(request);
    if (!geoAllowed) {
      return debug ? withDebug(res, `skipped: location ${cf.country || '?'}-${cf.regionCode || '?'}`) : res;
    }

    // Redirects (bare -> www, http -> https, trailing slash) are skipped, so the page the visitor
    // lands on gets the cookie and the row. 304 = browser revalidating a page it has cached.
    const isHtml = (res.headers.get('Content-Type') || '').includes('text/html');
    const isPage = (res.status >= 200 && res.status < 300 && isHtml) || res.status === 304;
    if (!isPage) {
      return debug ? withDebug(res, `skipped: status ${res.status}${isHtml ? '' : ' (not html)'}`) : res;
    }

    // Reuse the Wicked_ID from WKID_COOKIE when present and valid; otherwise create one.
    const existingId = cookies[WKID_COOKIE];
    const isNewSession = !existingId || !WKID_RE.test(existingId);
    const wickedId = isNewSession
      ? makeWickedId(request.headers.get('CF-Connecting-IP') || '', env.WKID_SECRET)
      : existingId;

    // Is this page view the entrance of a session?
    const ses = SES_RE.exec(cookies[SES_COOKIE] || '');
    const params = allowedParams(url.searchParams);
    const fp = Object.keys(params).length ? fingerprint(params) : '';
    let sessionId = ses ? ses[1] : null;
    let campaignFp = ses ? ses[2] : '';
    let entryReason = null;
    if (isNewSession) entryReason = 'new_visitor';
    else if (!sessionId) entryReason = 'new_session';
    else if (fp && fp !== campaignFp) entryReason = 'new_campaign';
    if (entryReason) { sessionId = crypto.randomUUID(); campaignFp = fp; }

    // Freshpaint ID: send it on the session's first row if present, otherwise in one
    // fp_id_update row as soon as it appears (or if it changes) during the session.
    const fpIds = readFreshpaintIds(cookies);
    const fpDeviceId = fpIds.deviceId;
    // Hash covers device AND distinct ID, so a Freshpaint identify() (distinct_id changes after
    // a form fill, for example) also sends one fp_id_update row.
    const fpHash = (fpIds.deviceId || fpIds.distinctId) ? fingerprint({ d: fpIds.deviceId || '', u: fpIds.distinctId || '' }) : '';
    const sentFpHash = !entryReason && ses ? (ses[3] || '') : '';
    if (!entryReason && fpHash && fpHash !== sentFpHash) entryReason = 'fp_id_update';
    const storedFpHash = entryReason ? fpHash : sentFpHash;

    if (entryReason) {
      const row = buildRow({ request, url, cookies, cf, wickedId, isNewSession, status: res.status, sessionId, entryReason, isSpeculative, fpIds });
      ctx.waitUntil(sendRow(env, row));
      if (debug) console.log('[PMQ] row', JSON.stringify(row));
    } else if (debug) {
      console.log('[PMQ] mid-session page view, not sent', url.pathname);
    }

    // Every tracked page view slides the session window forward (GA-style inactivity timeout).
    const timeoutMin = Number(env.SESSION_TIMEOUT_MIN) > 0 ? Number(env.SESSION_TIMEOUT_MIN) : DEFAULT_SESSION_TIMEOUT_MIN;
    const out = new Response(res.body, res);
    out.headers.append('Set-Cookie',
      `${SES_COOKIE}=${sessionId}.${campaignFp}.${storedFpHash}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=${timeoutMin * 60}`);
    if (isNewSession) {
      // Domain = registrable domain, so www. and the bare domain share one Wicked_ID.
      const domain = url.hostname.toLowerCase().split('.').slice(-2).join('.');
      out.headers.append('Set-Cookie',
        `${WKID_COOKIE}=${wickedId}; Domain=.${domain}; Path=/; Secure;` +
        `${WKID_HTTP_ONLY ? ' HttpOnly;' : ''} SameSite=Lax; Max-Age=${WKID_MAX_AGE}`);
    }
    if (debug) {
      out.headers.set('X-PMQ-Debug', `tracked: ${entryReason || 'mid-session'}; wkid=${isNewSession ? 'new' : 'existing'}; fp=${fpDeviceId ? 'yes' : 'no'}` +
        `${isSpeculative ? `; speculative=${speculation}` : ''}; v=${WORKER_VERSION}`);
    }
    return out;
  }
};

// DEBUG only: says why a page did or did not get the cookie (DevTools > Network > the page > Headers).
function withDebug(res, why) {
  const out = new Response(res.body, res);
  out.headers.set('X-PMQ-Debug', `${why}; v=${WORKER_VERSION}`);
  return out;
}

// Wicked_ID = BigInt( <date/time digits> + <IP digits> ) x BigInt( WKID_SECRET ), as lowercase hex.
//   date/time : the current UTC time to the millisecond, non-digits removed,
//               e.g. 2026-12-04T20:43:12.345Z -> 20261204204312345
//   IP        : fixed width, leading zeros kept (see ipToDigits), e.g. 203.0.113.7 -> 203000113007.
//   The two are joined into one number, multiplied by the secret key, and written in base 16.
// Example: 20261204204312345 + 203000113007 -> 20261204204312345203000113007 x key -> hex string.
// BigInt keeps every digit exactly (no rounding), however long the number gets.
let warnedNoSecret = false;
function makeWickedId(ip, secret, now = Date.now()) {
  const dateDigits = new Date(now).toISOString().replace(/\D/g, '');
  const keyDigits = String(secret || '').replace(/\D/g, '');
  if (!keyDigits || BigInt(keyDigits) === 0n) {
    // Never block tracking on a missing/invalid key: fall back to random, and say so in the logs.
    if (!warnedNoSecret) { console.error('[PMQ] WKID_SECRET missing or not a number: Wicked_ID falling back to random'); warnedNoSecret = true; }
    return [...crypto.getRandomValues(new Uint8Array(16))].map(b => b.toString(16).padStart(2, '0')).join('');
  }
  return (BigInt(dateDigits + ipToDigits(ip)) * BigInt(keyDigits)).toString(16);
}

// Fixed-width IP digits, so leading zeros are never dropped and every IP has the same length:
//   IPv4: each part padded to 3 digits      203.0.113.7  -> 203 000 113 007 -> 203000113007 (12 digits)
//   IPv6: all 8 groups (:: expanded), each group converted from hex to decimal and padded to
//         5 digits (max 65535)              2001:db8::7334 -> 08193 03512 00000 ... 29492 (40 digits)
//   IPv4-mapped IPv6 (::ffff:1.2.3.4) is treated as the IPv4 address.
// The date digits come first in the joined number, so these zeros survive the BigInt conversion.
function ipToDigits(ip) {
  const v = String(ip || '').trim().replace(/%.*$/, '');           // drop an IPv6 zone id (fe80::1%eth0)
  const v4 = v.match(/(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (v4) return v4.slice(1).map(o => o.padStart(3, '0')).join('');
  if (v.includes(':')) {
    const [head, tail] = v.split('::');
    const h = head ? head.split(':') : [];
    const t = tail ? tail.split(':') : [];
    const groups = v.includes('::') ? [...h, ...Array(Math.max(0, 8 - h.length - t.length)).fill('0'), ...t] : h;
    if (groups.length === 8 && groups.every(g => /^[0-9a-f]{1,4}$/i.test(g))) {
      return groups.map(g => String(parseInt(g, 16)).padStart(5, '0')).join('');
    }
  }
  return v.replace(/\D/g, '');                                    // unrecognised format: digits only
}

// Short, stable fingerprint of the ad params (FNV-1a, base36). Not security-sensitive.
function fingerprint(params) {
  const s = Object.keys(params).sort().map(k => `${k}=${params[k]}`).join('&');
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) { h ^= s.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; }
  return h.toString(36);
}

// ---- Request filtering --------------------------------------------------------------
// Returns why a request is skipped, or '' when it is a page load to track.
function isTrackablePageLoad(request) {
  if (request.method !== 'GET') return `method ${request.method}`;
  const h = request.headers;
  const dest = h.get('Sec-Fetch-Dest');
  if (dest ? dest !== 'document' : !(h.get('Accept') || '').includes('text/html')) return `not a page (${dest || 'no html accept'})`;
  if (BOT_UA.test(h.get('User-Agent') || '')) return 'bot user agent';
  if (SKIP_PATH.test(new URL(request.url).pathname)) return 'excluded path';
  return '';
}

// ---- Row construction ---------------------------------------------------------------
function buildRow({ request, url, cookies, cf, wickedId, isNewSession, status, sessionId = null, entryReason = null, isSpeculative = false, fpIds = {} }) {
  const now = new Date().toISOString();
  const params = allowedParams(url.searchParams);
  const adSource = classifySource(params);
  const tc = readTrackingCookie(cookies[TRACKING_COOKIE]);
  const latestAdSource = adSource || (tc && tc.urlParams && tc.urlParams.latest_ad_source) || null;
  const device = parseDevice(request.headers);
  const host = url.hostname.toLowerCase();
  const domain = host.split('.').slice(-2).join('.');

  return {
    event_id: crypto.randomUUID(),
    event_ts: now,
    created_date: localDate(now, cf.timezone),   // YYYY-MM-DD in the visitor's time zone (UTC if unknown)
    Wicked_ID: wickedId,
    fp_device_id: fpIds.deviceId || null,     // Freshpaint device ID (see fp_id_source)
    fp_distinct_id: fpIds.distinctId || null, // Freshpaint distinct_id from the perfalytics cookie
    fp_id_source: fpIds.source || null,       // impression_cookie | perfalytics_cookie
    is_new_session: isNewSession,         // kept for compatibility: true = Wicked_ID created (new visitor)
    session_id: sessionId,
    entry_reason: entryReason,            // new_visitor | new_session | new_campaign | fp_id_update
    is_speculative: isSpeculative,        // Chrome preloaded the page (address bar / search results)
    has_tracking_cookie: !!tc,

    host,
    market: MARKETS[domain] || null,
    page_path: url.pathname.slice(0, 500),
    referrer_host: referrerHost(request.headers.get('Referer'), host),
    http_status: status,

    ...Object.fromEntries(ALLOWED_PARAMS.map(k => [k, params[k] || null])),
    ad_source: adSource,
    latest_ad_source: latestAdSource,
    tracking_number: AD_PHONE_NUMBERS[latestAdSource] || null,

    // From the browser-set PMQ_TrackingData cookie, when present (absent on the very first page view).
    cookie_created: validTs(tc && tc.created),
    cookie_last_updated: validTs(tc && tc.lastUpdated),
    first_touch_ts: validTs(tc && tc.first_touch && tc.first_touch.ts),
    first_touch_source: (tc && tc.first_touch && tc.first_touch.source) || null,
    first_touch_json: tc && tc.first_touch ? JSON.stringify(tc.first_touch).slice(0, 4000) : null,

    country: cf.country || null,
    region: cf.region || null,
    region_code: cf.regionCode || null,
    city: cf.city || null,
    timezone: cf.timezone || null,

    device_type: device.device,
    os: device.os,
    browser: device.browser,
    browser_version: device.browserVersion,
    user_agent: (request.headers.get('User-Agent') || '').slice(0, 500) || null,

    worker_version: WORKER_VERSION
  };
}

function allowedParams(sp) {
  const out = {};
  for (const k of ALLOWED_PARAMS) {
    const v = sp.get(k);
    if (v && v !== 'null' && v !== 'undefined') out[k] = v.slice(0, MAX_VALUE_LEN);
  }
  return out;
}

function classifySource(p) {
  for (const k in CLICK_ID_SOURCE) if (p[k]) return CLICK_ID_SOURCE[k];
  if (p.utm_source) {
    const s = p.utm_source.toLowerCase().trim();
    return SOURCE_ALIASES[s] || s;
  }
  return null;
}

// Calendar date of the row in the visitor's local time zone (Cloudflare's guess from the IP),
// so a visit at 9 pm Eastern is dated that day, not the next UTC day. Falls back to UTC.
function localDate(iso, tz) {
  try {
    if (tz) return new Intl.DateTimeFormat('en-CA', { timeZone: tz, year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(iso));
  } catch { /* unknown time zone */ }
  return iso.slice(0, 10);
}

// Returns { deviceId, distinctId, source, cookieName, keys } from whichever Freshpaint cookie exists.
function readFreshpaintIds(cookies) {
  const impression = readFpDeviceId(cookies[FP_COOKIE]);
  const out = { deviceId: impression, distinctId: null, source: impression ? 'impression_cookie' : null, cookieName: null, keys: [] };
  const name = Object.keys(cookies).find(k => FP_JS_COOKIE_RE.test(k));
  if (!name) return out;
  out.cookieName = name;
  let j = null;
  try { j = JSON.parse(decodeURIComponent(cookies[name])); } catch { /* not JSON */ }
  if (!j || typeof j !== 'object') return out;
  out.keys = Object.keys(j).slice(0, 30);
  const clean = v => (v === undefined || v === null || v === '') ? null : String(v).slice(0, FP_MAX_LEN);
  out.distinctId = clean(j.distinct_id);
  if (!out.deviceId) {
    // Mixpanel-style SDKs store the device ID as $device_id; anonymous distinct_ids look like "$device:<id>".
    const dev = clean(j.$device_id) || clean(j.device_id) ||
      (out.distinctId && out.distinctId.startsWith('$device:') ? out.distinctId.slice(8) : null);
    if (dev) { out.deviceId = dev; out.source = 'perfalytics_cookie'; }
  }
  if (!out.source && out.distinctId) out.source = 'perfalytics_cookie';
  return out;
}

function readFpDeviceId(raw) {
  if (!raw) return null;
  let v = raw;
  try { v = decodeURIComponent(raw); } catch { /* keep raw */ }
  v = v.replace(/^"|"$/g, '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, FP_MAX_LEN);
  return v || null;
}

function readTrackingCookie(raw) {
  if (!raw) return null;
  try { return JSON.parse(decodeURIComponent(raw)); } catch { return null; }
}

function validTs(v) {
  if (!v) return null;
  const d = new Date(v);
  return isNaN(d) ? null : d.toISOString();
}

function referrerHost(ref, selfHost) {
  if (!ref) return null;
  try {
    const h = new URL(ref).hostname.toLowerCase();
    return h === selfHost ? null : h;      // internal navigation is not a referrer
  } catch { return null; }
}

// Client hints first (Chromium sends low-entropy hints by default over HTTPS), UA fallback.
function parseDevice(h) {
  const d = { device: 'Unknown', os: 'Unknown', browser: 'Unknown', browserVersion: null };
  const ua = h.get('User-Agent') || '';
  const chUa = h.get('Sec-CH-UA');
  if (chUa) {
    const brands = [...chUa.matchAll(/"([^"]+)";v="([^"]+)"/g)]
      .map(m => ({ brand: m[1], version: m[2] }))
      .filter(b => !/not.?a.?brand/i.test(b.brand));
    const pick = brands.find(b => b.brand !== 'Chromium') || brands[0];
    if (pick) { d.browser = pick.brand; d.browserVersion = pick.version; }
    const plat = (h.get('Sec-CH-UA-Platform') || '').replace(/"/g, '');
    if (plat) d.os = plat;
    const mob = h.get('Sec-CH-UA-Mobile');
    if (mob) d.device = mob === '?1' ? 'Mobile' : 'Desktop';
    return d;
  }
  if (/iPhone|iPad|iPod/i.test(ua)) d.os = 'iOS';
  else if (/Android/i.test(ua)) d.os = 'Android';
  else if (/Windows NT/i.test(ua)) d.os = 'Windows';
  else if (/Mac OS X/i.test(ua)) d.os = 'macOS';
  else if (/Linux/i.test(ua)) d.os = 'Linux';
  const m = ua.match(/(Edg|OPR|CriOS|FxiOS|Firefox|Chrome)\/(\d+(\.\d+)?)/);
  const s = ua.match(/Version\/(\d+(\.\d+)?).*Safari/);
  if (m) {
    d.browser = { Edg: 'Edge', OPR: 'Opera', CriOS: 'Chrome', FxiOS: 'Firefox' }[m[1]] || m[1];
    d.browserVersion = m[2];
  } else if (s) { d.browser = 'Safari'; d.browserVersion = s[1]; }
  if (/iPhone/i.test(ua)) d.device = 'iPhone';
  else if (/iPad/i.test(ua)) d.device = 'iPad';
  else if (/Android/i.test(ua)) d.device = /Mobile/i.test(ua) ? 'Android Phone' : 'Android Tablet';
  else if (/Macintosh/i.test(ua)) d.device = 'Mac';
  else if (/Windows/i.test(ua)) d.device = 'Windows PC';
  return d;
}

// No decodeURIComponent on cookie names/values here: one malformed cookie on the domain
// must never throw. PMQ_TrackingData is decoded separately inside a try/catch.
function parseCookies(header) {
  const out = {};
  if (!header) return out;
  for (const part of header.split(';')) {
    const i = part.indexOf('=');
    if (i > -1) out[part.slice(0, i).trim()] = part.slice(i + 1).trim();
  }
  return out;
}

// ---- Destinations ---------------------------------------------------------------------
// BigQuery and FORWARD_URL are independent: each runs if configured, and one failing never
// stops the other.
const BQ_KEYS = ['GCP_PROJECT_ID', 'BQ_DATASET', 'BQ_TABLE', 'GCP_SA_EMAIL', 'GCP_SA_PRIVATE_KEY'];
const isSet = v => !!v && v !== 'REPLACE_ME' && !String(v).startsWith('REPLACE_ME');

async function diagnostics(request, env) {
  const url = new URL(request.url);
  const cookies = parseCookies(request.headers.get('Cookie'));
  const cf = request.cf || {};
  const fpIds = readFreshpaintIds(cookies);
  const wkid = cookies[WKID_COOKIE] || null;
  const report = {
    worker_version: WORKER_VERSION,
    checked_at: new Date().toISOString(),
    your_location: { country: cf.country || null, region_code: cf.regionCode || null, timezone: cf.timezone || null,
      tracked: cf.country === 'US' && (cf.regionCode || '').toUpperCase() !== 'CA' },
    cookies_your_browser_sent: Object.keys(cookies),
    WKID_COOKIE: wkid, WKID_COOKIE_valid: !!(wkid && WKID_RE.test(wkid)),
    fp_impression_device_id: readFpDeviceId(cookies[FP_COOKIE]),
    freshpaint: { perfalytics_cookie: fpIds.cookieName, keys_in_it: fpIds.keys,
      fp_device_id: fpIds.deviceId, fp_distinct_id: fpIds.distinctId, fp_id_source: fpIds.source },
    session_cookie: cookies[SES_COOKIE] || null,
    config: {
      bigquery: Object.fromEntries(BQ_KEYS.map(k => [k, isSet(env[k]) ? (k === 'GCP_SA_PRIVATE_KEY' ? 'set' : env[k]) : 'MISSING'])),
      FORWARD_URL: isSet(env.FORWARD_URL) ? 'set' : 'off',
      WKID_SECRET: env.WKID_SECRET ? 'set' : 'MISSING',
      SESSION_TIMEOUT_MIN: env.SESSION_TIMEOUT_MIN || `${DEFAULT_SESSION_TIMEOUT_MIN} (default)`
    }
  };
  const row = buildRow({ request, url, cookies, cf, wickedId: wkid && WKID_RE.test(wkid) ? wkid : '0',
    isNewSession: false, status: 200, sessionId: null, entryReason: 'debug_test', fpIds });
  report.test_row_event_id = row.event_id;
  const t0 = Date.now();
  report.bigquery_test_insert = BQ_KEYS.every(k => isSet(env[k]))
    ? await insertRow(env, row).then(() => `OK (${Date.now() - t0} ms)`, e => `FAILED: ${String(e)}`)
    : 'skipped: BigQuery not fully configured';
  report.forward_test = isSet(env.FORWARD_URL)
    ? await forwardRow(env, row).then(() => 'OK', e => `FAILED: ${String(e)}`)
    : 'skipped: FORWARD_URL off';
  return new Response(JSON.stringify(report, null, 2), {
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' }
  });
}

async function sendRow(env, row) {
  const jobs = [];
  // BigQuery counts as "on" once GCP_PROJECT_ID is filled in; then every key must be set.
  const bqSet = BQ_KEYS.filter(k => isSet(env[k]));
  if (bqSet.length === BQ_KEYS.length) {
    jobs.push(insertRow(env, row).catch(err => console.error('[PMQ] BigQuery insert failed', String(err))));
  } else if (isSet(env.GCP_PROJECT_ID)) {
    console.error('[PMQ] BigQuery partly configured, skipped. Missing:', BQ_KEYS.filter(k => !isSet(env[k])).join(', '));
  }
  if (isSet(env.FORWARD_URL)) {
    jobs.push(forwardRow(env, row).catch(err => console.error('[PMQ] forward failed', String(err))));
  }
  if (!jobs.length) console.error('[PMQ] no destination configured (BigQuery or FORWARD_URL)');
  await Promise.all(jobs);
}

// POSTs the same row object BigQuery receives, as a JSON body.
async function forwardRow(env, row) {
  const headers = { 'Content-Type': 'application/json', 'User-Agent': `pmq-pageview-worker/${WORKER_VERSION}` };
  if (env.FORWARD_SECRET) headers['X-PMQ-Secret'] = env.FORWARD_SECRET;   // optional shared secret
  const res = await fetch(env.FORWARD_URL, {
    method: 'POST',
    headers,
    body: JSON.stringify(row),
    signal: AbortSignal.timeout(10000)
  });
  if (!res.ok) throw new Error(`HTTP ${res.status}: ${(await res.text().catch(() => '')).slice(0, 300)}`);
}

// ---- BigQuery streaming insert --------------------------------------------------------
async function insertRow(env, row) {
  const token = await getAccessToken(env);
  const endpoint = `https://bigquery.googleapis.com/bigquery/v2/projects/${env.GCP_PROJECT_ID}` +
    `/datasets/${env.BQ_DATASET}/tables/${env.BQ_TABLE}/insertAll`;
  const res = await fetch(endpoint, {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      ignoreUnknownValues: true,     // a column dropped from the table must not reject the row
      rows: [{ insertId: row.event_id, json: row }]   // insertId = best-effort dedupe on retries
    })
  });
  const body = await res.json().catch(() => ({}));
  if (res.status === 401) cachedToken = null;
  if (!res.ok) throw new Error(`insertAll HTTP ${res.status}: ${JSON.stringify(body).slice(0, 500)}`);
  if (body.insertErrors) throw new Error(`insertAll row errors: ${JSON.stringify(body.insertErrors).slice(0, 500)}`);
}

// Service-account JWT -> OAuth access token, cached per isolate until 5 min before expiry.
let cachedToken = null;
let cachedKey = null;

async function getAccessToken(env) {
  if (cachedToken && cachedToken.exp - 300 > Date.now() / 1000) return cachedToken.token;
  const iat = Math.floor(Date.now() / 1000);
  const claims = {
    iss: env.GCP_SA_EMAIL,
    scope: 'https://www.googleapis.com/auth/bigquery.insertdata',
    aud: 'https://oauth2.googleapis.com/token',
    iat, exp: iat + 3600
  };
  const enc = obj => b64url(new TextEncoder().encode(JSON.stringify(obj)));
  const unsigned = `${enc({ alg: 'RS256', typ: 'JWT' })}.${enc(claims)}`;
  const key = cachedKey || (cachedKey = await importKey(env.GCP_SA_PRIVATE_KEY));
  const sig = await crypto.subtle.sign('RSASSA-PKCS1-v1_5', key, new TextEncoder().encode(unsigned));
  const res = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({
      grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer',
      assertion: `${unsigned}.${b64url(new Uint8Array(sig))}`
    })
  });
  const j = await res.json().catch(() => ({}));
  if (!res.ok || !j.access_token) throw new Error(`token HTTP ${res.status}: ${JSON.stringify(j).slice(0, 300)}`);
  cachedToken = { token: j.access_token, exp: iat + (j.expires_in || 3600) };
  return cachedToken.token;
}

async function importKey(pem) {
  // Accepts the PEM with real newlines or with literal "\n" (as copied from the JSON key file).
  const b64 = pem.replace(/\\n/g, '\n').replace(/-----[^-]+-----/g, '').replace(/\s+/g, '');
  const der = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
  return crypto.subtle.importKey('pkcs8', der, { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['sign']);
}

function b64url(bytes) {
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

// Exported for tests only.
export const _test = { makeWickedId, ipToDigits, buildRow, isTrackablePageLoad, parseDevice, classifySource, importKey, getAccessToken, insertRow, sendRow, forwardRow };
