// Stubs mínimos — substituem os helpers do projeto BadgeMaxxer original.
// streamBadgeRunner.js importa daqui; sem isso o Node morre na primeira linha.

const https = require('https');
const crypto = require('crypto');

const USER_AGENT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) discord/1.0.9289 Chrome/128.0.6613.186 Electron/32.2.7 Safari/537.36';

function _httpJson(method, url, headers, body) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const bodyStr = body ? (typeof body === 'string' ? body : JSON.stringify(body)) : null;
    const req = https.request({
      hostname: u.hostname, port: 443, path: u.pathname + u.search, method,
      headers: { ...headers, ...(bodyStr ? { 'content-length': Buffer.byteLength(bodyStr) } : {}) },
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const raw = Buffer.concat(chunks).toString();
        let data; try { data = JSON.parse(raw); } catch { data = raw; }
        resolve({ status: res.statusCode, data, headers: res.headers });
      });
    });
    req.setTimeout(20000, () => req.destroy(new Error('HTTP timeout')));
    req.on('error', reject);
    if (bodyStr) req.write(bodyStr);
    req.end();
  });
}

async function buildSuperProperties(launchSignature, heartbeatSessionId) {
  const props = {
    os: 'Windows', browser: 'Discord Client', device: '', system_locale: 'pt-BR',
    browser_user_agent: USER_AGENT, browser_version: '32.2.7', os_version: '10.0.26200',
    referrer: '', referring_domain: '', referrer_current: '', referring_domain_current: '',
    release_channel: 'stable', client_version: '1.0.9289',
    client_build_number: Number(process.env.CLIENT_BUILD_NUMBER) || 594031,
    native_build_number: 88414, client_event_source: null,
  };
  const encoded = Buffer.from(JSON.stringify(props)).toString('base64');
  return { encoded, userAgent: USER_AGENT, props, launchSignature, heartbeatSessionId };
}

async function getAnalyticsToken(userToken) {
  const r = await _httpJson('GET',
    'https://discord.com/api/v9/users/@me?with_analytics_token=true',
    { authorization: userToken, 'user-agent': USER_AGENT });
  if (r.status === 401) throw new Error('UNAUTHORIZED');
  return (r.data && r.data.analytics_token) || null;
}

async function ensureTelemetryConsent(userToken, superProps, userAgent, cookie) {
  // Tenta ativar consentimento de uso de dados — sem isso /science retorna 403
  try {
    await _httpJson('POST', 'https://discord.com/api/v9/users/@me/consent',
      { authorization: userToken, 'content-type': 'application/json', 'user-agent': userAgent,
        'x-super-properties': superProps, cookie: cookie || '' },
      { grant: ['usage_statistics'], revoke: [] });
    return { ok: true, warning: '' };
  } catch (e) {
    return { ok: false, warning: 'Falha ao ativar consentimento: ' + e.message };
  }
}

async function fetchUserBadges() { return []; }
function summarizeBadge() { return ''; }

async function fetchBaseCookie() {
  try {
    const r = await _httpJson('GET', 'https://discord.com/', { 'user-agent': USER_AGENT });
    const set = r.headers['set-cookie'] || [];
    return set.map((c) => c.split(';')[0]).join('; ');
  } catch { return ''; }
}

function mergeCookies(a, b) {
  const parts = [a, b].filter(Boolean).join('; ').split(';').map((s) => s.trim()).filter(Boolean);
  const seen = new Map();
  for (const p of parts) {
    const eq = p.indexOf('=');
    if (eq < 0) continue;
    seen.set(p.slice(0, eq), p.slice(eq + 1));
  }
  return Array.from(seen.entries()).map(([k, v]) => `${k}=${v}`).join('; ');
}

async function postTelemetryBatch(analyticsToken, userToken, cookie, superProps, events, userAgent) {
  if (!analyticsToken) return 0;
  const body = { token: analyticsToken, events };
  const r = await _httpJson('POST', 'https://discord.com/api/v9/science',
    { authorization: userToken, 'content-type': 'application/json',
      'user-agent': userAgent || USER_AGENT, 'x-super-properties': superProps,
      cookie: cookie || '' }, body);
  return r.status;
}

module.exports = {
  buildSuperProperties, getAnalyticsToken, ensureTelemetryConsent,
  fetchUserBadges, summarizeBadge, fetchBaseCookie, mergeCookies, postTelemetryBatch,
};
