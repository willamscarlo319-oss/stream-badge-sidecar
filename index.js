// HTTP API que o bot Python chama: POST /start, POST /stop, GET /status.
// Railway expõe process.env.PORT. API_KEY obrigatória pra evitar que terceiros usem.

const http = require('http');
const { runStreamBadge, cancelStreamBadge, isStreamActive } = require('./streamBadgeRunner');

const PORT = Number(process.env.PORT) || 3000;
const API_KEY = process.env.API_KEY || '';

// streamBadgeRunner espera `client.users.fetch(userId)` — stub mínimo.
const fakeClient = {
  users: {
    fetch: async (id) => ({
      id, mention: `<@${id}>`,
      send: async (_) => null,  // DMs desabilitadas no sidecar
    }),
  },
  guilds: { cache: new Map() },
};

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks)) : {}); }
      catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}

function reply(res, status, obj) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(obj));
}

const server = http.createServer(async (req, res) => {
  if (API_KEY && req.headers['x-api-key'] !== API_KEY) {
    return reply(res, 401, { error: 'invalid api key' });
  }

  if (req.method === 'GET' && req.url === '/health') {
    return reply(res, 200, { ok: true, activeFor: null });
  }

  if (req.method === 'GET' && req.url.startsWith('/status/')) {
    const userId = req.url.split('/')[2];
    return reply(res, 200, { userId, active: isStreamActive(userId) });
  }

  if (req.method === 'POST' && req.url === '/start') {
    let body;
    try { body = await readBody(req); }
    catch (e) { return reply(res, 400, { error: 'bad json: ' + e.message }); }
    const { userToken, userId, viewerToken, guildId, channelId, initialCountedMs } = body;
    if (!userToken || !userId || !guildId || !channelId) {
      return reply(res, 400, { error: 'missing userToken/userId/guildId/channelId' });
    }
    runStreamBadge(
      userToken, userId, fakeClient, guildId, channelId, viewerToken || '',
      { initialCountedMs: Number(initialCountedMs) || 0 },
    ).catch((err) => console.error('[sidecar] runStreamBadge err:', err.message));
    return reply(res, 202, { ok: true, userId });
  }

  if (req.method === 'POST' && req.url === '/stop') {
    let body;
    try { body = await readBody(req); }
    catch (e) { return reply(res, 400, { error: 'bad json: ' + e.message }); }
    const ok = await cancelStreamBadge(body.userId);
    return reply(res, 200, { ok });
  }

  reply(res, 404, { error: 'not found' });
});

server.listen(PORT, () => {
  console.log(`[sidecar] listening on :${PORT} (API_KEY ${API_KEY ? 'set' : 'MISSING'})`);
});
