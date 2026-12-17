// Stream Badge Runner — implementação completa alinhada ao BadgeMaxxer-main (Streamer.js + Watcher).
//
// O que mudou em relação à versão anterior (e por que agora funciona):
//  1. Mídia real Go Live via @dank074/discord-video-stream + ffmpeg-static (H.264 320x180@10fps + Opus)
//     com criptografia DAVE E2EE e WebRTC, além de upload periódico de preview JPEG.
//  2. Gateway correto: op 4 com flags=2, op 41 (client-init) e op 22 (paused=false).
//  3. Telemetria /api/v9/science completa do stream (video_stream_started, secure_frames_transition,
//     video_stream_ended etc.) + checagem/ativação de consentimento (/users/@me/consent).
//  4. Viewer (Watcher) real na chamada e na stream: conexões Voice WS v8 + UDP Discovery +
//     keepalive + DAVE MLS (@snazzah/davey) tanto para a voz quanto para cada stream ativa.

const net = require('net');
const WebSocket = require('ws');
const https = require('https');
const crypto = require('crypto');
const dgram = require('dgram');
const dns = require('dns').promises;
const { execFile } = require('child_process');
const { EventEmitter } = require('events');
const davey = require('@snazzah/davey');
const rawFfmpegStatic = (() => {
  try { return require('ffmpeg-static'); } catch { return null; }
})();

let resolvedFfmpegPath = process.env.FFMPEG_PATH || rawFfmpegStatic || 'ffmpeg';
let ffmpegSupportsAudio = true;
let ffmpegSetupPromise = null;

function execText(bin, args, timeoutMs = 8000) {
  return new Promise((resolve) => {
    execFile(bin, args, { encoding: 'utf8', maxBuffer: 4 * 1024 * 1024, timeout: timeoutMs, windowsHide: true }, (err, stdout) => {
      resolve(err ? null : String(stdout || ''));
    });
  });
}

async function probeFfmpegBinary(bin) {
  const encoders = await execText(bin, ['-hide_banner', '-encoders']);
  if (!encoders || !/\blibx264\b/.test(encoders)) return null;
  const filters = (await execText(bin, ['-hide_banner', '-filters'])) || '';
  const hasAzmq = /\bazmq\b/.test(filters);
  const hasOpus = /\blibopus\b/.test(encoders);
  return { path: bin, hasAzmq, hasOpus, supportsAudio: hasAzmq && hasOpus };
}

function resolveFfmpegSetup() {
  if (!ffmpegSetupPromise) {
    ffmpegSetupPromise = (async () => {
      const candidates = Array.from(new Set([process.env.FFMPEG_PATH, rawFfmpegStatic, 'ffmpeg'].filter(Boolean)));
      let videoOnlyFallback = null;
      for (const bin of candidates) {
        const info = await probeFfmpegBinary(bin);
        if (!info) continue;
        if (info.supportsAudio) {
          resolvedFfmpegPath = info.path;
          ffmpegSupportsAudio = true;
          process.env.FFMPEG_PATH = resolvedFfmpegPath;
          return info;
        }
        if (!videoOnlyFallback) videoOnlyFallback = info;
      }
      if (videoOnlyFallback) {
        resolvedFfmpegPath = videoOnlyFallback.path;
        ffmpegSupportsAudio = false;
        process.env.FFMPEG_PATH = resolvedFfmpegPath;
        console.warn('[streamBadgeRunner] FFmpeg sem filtro azmq ou encoder libopus — transmitindo vídeo H.264 sem áudio.');
        return videoOnlyFallback;
      }
      ffmpegSetupPromise = null;
      throw new Error('FFmpeg com libx264 não encontrado no sistema.');
    })();
  }
  return ffmpegSetupPromise;
}

if (!process.env.FFMPEG_PATH) {
  process.env.FFMPEG_PATH = resolvedFfmpegPath;
}

const {
  buildSuperProperties,
  getAnalyticsToken,
  ensureTelemetryConsent,
  fetchUserBadges,
  summarizeBadge,
  fetchBaseCookie,
  mergeCookies,
  postTelemetryBatch,
} = require('./badgeRunner');

// Lazy-load do pacote ESM @dank074/discord-video-stream após garantir FFMPEG_PATH correto
let videoStreamLibPromise = null;
async function loadVideoStreamLib() {
  await resolveFfmpegSetup();
  if (!videoStreamLibPromise) {
    videoStreamLibPromise = import('@dank074/discord-video-stream');
  }
  return videoStreamLibPromise;
}

/**
 * Executa dvs.prepareStream protegendo os sockets de Unix pipe / named pipe do fluent-ffmpeg-simplified
 * contra eventos 'error' (ECONNRESET / EPIPE) não tratados quando o FFmpeg encerra ou é abortado.
 */
function safePrepareStream(dvs, input, opts, cancelSignal) {
  const origCreateServer = net.createServer;
  net.createServer = function wrappedCreateServer(...args) {
    const server = origCreateServer.apply(this, args);
    server.on('error', () => {});
    server.on('connection', (sock) => {
      sock.on('error', () => {});
    });
    return server;
  };
  let prepared;
  try {
    prepared = dvs.prepareStream(input, opts, cancelSignal);
  } finally {
    net.createServer = origCreateServer;
  }
  if (prepared?.output?.on) {
    prepared.output.on('error', () => {});
  }
  return prepared;
}

// ── Constantes ──────────────────────────────────────────────────────────────────

const GATEWAY_URL = 'wss://gateway.discord.gg/?v=9&encoding=json';
const ORIGIN = 'https://discord.com';
const FATAL_CLOSE_CODES = new Set([4004, 4010, 4011, 4012, 4013, 4014]);
const NO_RESUME_CLOSE_CODES = new Set([4007, 4009]);

const RELEVANT_EVENTS = new Set([
  'READY',
  'RESUMED',
  'VOICE_STATE_UPDATE',
  'VOICE_SERVER_UPDATE',
  'STREAM_CREATE',
  'STREAM_UPDATE',
  'STREAM_SERVER_UPDATE',
  'STREAM_DELETE',
]);
const RAW_DISPATCH_RE = /^\{"t":"([A-Z0-9_]+)","s":(\d+),"op":0/;

const USER_AGENT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) discord/1.0.9253 Chrome/148.0.7778.280 Electron/42.7.1 Safari/537.36';

const VOICE_BACKEND = '0.22.4';
const STREAM_BACKEND = '0.22.4+shauno.link.protocol.awareness-e5c426be5';
const RTC_WORKER = '1.7.10';
const GUILD_TIER = { NONE: 0, TIER_1: 1, TIER_2: 2, TIER_3: 3 };

const STREAM_CFG = {
  width: 320,
  height: 180,
  fps: 10,
  bitrateKbps: 120,
  maxBitrateKbps: 160,
  rotateIntervalMs: 4 * 60 * 60 * 1000, // 4h
  dmUpdateIntervalMs: 5 * 60 * 1000, // 5m
  previewEveryMs: 5 * 60 * 1000, // 5m
  viewerJoinDelayMs: 5000, // Watcher espera 5s após Go Live (stream_watcher.py STREAM_JOIN_DELAY)
  viewerGraceMs: 3000, // Streamer espera 3s com viewer antes de mandar /science
};

const DAVE_MODES = ['aead_xchacha20_poly1305_rtpsize', 'aead_aes256_gcm_rtpsize'];

const STREAM_TIERS = [
  { level: 1, name: 'Acabou de chegar', hours: 1 },
  { level: 2, name: 'Ainda se conhecendo', hours: 5 },
  { level: 3, name: 'Na Galera', hours: 20 },
  { level: 4, name: 'Na Vitrine', hours: 75 },
  { level: 5, name: 'Lança-tendências', hours: 150 },
  { level: 6, name: 'Nos Holofotes', hours: 300 },
  { level: 7, name: 'Estrela', hours: 500 },
  { level: 8, name: 'Sensação', hours: 1000 },
  { level: 9, name: 'Personalidade', hours: 2000 },
  { level: 10, name: 'Fenômeno', hours: 5000 },
];

const LOADING = '<a:308215loading:1542993472749969489>';
const TICK = '<:tick:1533064242280796200>';
const CROSS = '<:x:1533064240661794866>';
const WARNING = '<:warningemoji:1571160080286486649>';

const STREAMER_RECONNECT_ATTEMPTS = 15;
const VIEWER_RECONNECT_ATTEMPTS = 30;
const CONNECT_TIMEOUT_MS = 30000;
const VOICE_LOST_GRACE_MS = 5000;
const VOICE_LEAVE_GRACE_MS = 8000;
const VOICE_MOVE_GRACE_MS = 3000;
const JOIN_VOICE_TIMEOUT_MS = 20000;

// Rastreia sessões ativas por userId e viewers compartilhados por channelId
const activeSessions = new Map();
const activeViewers = new Map();

// ── Utilidades ──────────────────────────────────────────────────────────────────

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function backoffMs(attempt, base = 3000, cap = 60000) {
  return Math.min(cap, base * 2 ** Math.min(attempt, 6)) + Math.floor(Math.random() * 2000);
}

function rnd(a, b) {
  return a + Math.floor(Math.random() * (b - a + 1));
}

function hostOf(ep) {
  return String(ep || '').replace(/^[a-z]+:\/\//, '').replace(/\/.*$/, '').replace(/:\d+$/, '');
}

function regionOf(host) {
  const h = String(host || '').split('.')[0];
  const m = h.match(/^((?:c-)?[a-z]+)\d/);
  return m ? m[1] : h.replace(/\d+$/, '').replace(/-+$/, '') || null;
}

function backendFor(host) {
  return String(host || '').startsWith('c-') ? STREAM_BACKEND : VOICE_BACKEND;
}

function zeros(names) {
  return Object.fromEntries(names.map((n) => [n, 0]));
}

function nulls(names) {
  return Object.fromEntries(names.map((n) => [n, null]));
}

function withPct(pre, ps) {
  return ps.map((p) => pre + p);
}

function formatHours(ms) {
  const totalSec = Math.floor(ms / 1000);
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (h > 0) return `${h}h ${String(m).padStart(2, '0')}m ${String(s).padStart(2, '0')}s`;
  if (m > 0) return `${m}m ${String(s).padStart(2, '0')}s`;
  return `${s}s`;
}

function getCurrentTier(totalHours) {
  let current = null;
  let next = STREAM_TIERS[0];
  for (let i = STREAM_TIERS.length - 1; i >= 0; i--) {
    if (totalHours >= STREAM_TIERS[i].hours) {
      current = STREAM_TIERS[i];
      next = STREAM_TIERS[i + 1] || null;
      break;
    }
  }
  return { current, next };
}

function buildProgressText(elapsedMs, guildName, channelName, viewerCount, sciOk, badgeLine) {
  const elapsedHours = elapsedMs / (1000 * 60 * 60);
  const { current, next } = getCurrentTier(elapsedHours);

  let text = `## ${LOADING} Stream Badge — Transmitindo\n\n`;
  text += `> **Servidor:** ${guildName}\n`;
  text += `> **Canal:** ${channelName}\n`;
  text += `> **Tempo contado (sessão):** ${formatHours(elapsedMs)}\n`;
  text += `> **Viewers na chamada:** ${viewerCount} · **Telemetria Discord:** ${sciOk ? 'Ativa (204)' : 'Aguardando'}\n`;
  if (badgeLine) text += `> ${badgeLine}\n`;
  text += '\n';

  if (current) {
    text += `${TICK} **Nível ${current.level}** — *${current.name}* (${current.hours}h) ✔\n`;
  }
  if (next) {
    const remaining = Math.max(0, next.hours - elapsedHours);
    text += `${LOADING} **Próximo nível ${next.level}** — *${next.name}* (${next.hours}h) — faltam ~${remaining.toFixed(1)}h\n`;
  } else {
    text += `${TICK} **Nível máximo atingido!**\n`;
  }

  text += `\n> ${WARNING} **Importante:** As horas só contam enquanto houver viewer conectado assistindo e o consentimento de privacidade estiver ativo.`;
  return text;
}

function httpRequest(method, url, headers, body = null) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url);
    const bodyStr = body ? (typeof body === 'string' ? body : JSON.stringify(body)) : null;
    const opts = {
      hostname: parsed.hostname,
      port: 443,
      path: parsed.pathname + parsed.search,
      method,
      headers: {
        ...headers,
        ...(bodyStr ? { 'content-length': Buffer.byteLength(bodyStr) } : {}),
      },
    };

    const req = https.request(opts, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const raw = Buffer.concat(chunks).toString();
        let data;
        try { data = JSON.parse(raw); } catch { data = raw; }
        resolve({ status: res.statusCode, data });
      });
    });
    req.setTimeout(20000, () => req.destroy(new Error('Timeout na requisição HTTP')));
    req.on('error', reject);
    if (bodyStr) req.write(bodyStr);
    req.end();
  });
}

function makeHttpHeaders(token, superProps, userAgent = USER_AGENT) {
  return {
    authorization: token,
    'content-type': 'application/json',
    accept: '*/*',
    'accept-language': 'pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7',
    'user-agent': userAgent,
    'x-super-properties': superProps,
    origin: ORIGIN,
    referer: 'https://discord.com/channels/@me',
  };
}

// ── Telemetria /api/v9/science para Go Live (portado de Streamer/Streamer.js) ───

class StreamScienceClient {
  constructor(userToken, superProps, analyticsToken, cookie, userAgent, launchSignature, heartbeatSessionId, launchTs) {
    this.userToken = userToken;
    this.superProps = superProps;
    this.analyticsToken = analyticsToken;
    this.cookie = cookie;
    this.userAgent = userAgent;
    this.launchSignature = launchSignature;
    this.heartbeatSessionId = heartbeatSessionId;
    this.launchTs = launchTs;
    this.seq = rnd(15, 34);
    this.uuidBase = Buffer.concat([crypto.randomBytes(16), crypto.randomBytes(2), Buffer.from([0, 0])]);
  }

  _clientUuid(n) {
    const b = Buffer.alloc(24);
    this.uuidBase.copy(b);
    b.writeUInt32LE(Math.max(n, 0) >>> 0, 20);
    return b.toString('base64');
  }

  async post(eventSpecs) {
    if (!this.analyticsToken) {
      try {
        this.analyticsToken = await getAnalyticsToken(this.userToken, this.superProps, this.userAgent);
      } catch (err) {
        return { ok: false, info: err.message };
      }
    }

    const now = Date.now();
    const events = eventSpecs.map(([type, props, ago = 0]) => {
      const n = ++this.seq;
      const track = now - ago;
      return {
        type,
        properties: {
          client_track_timestamp: track,
          client_heartbeat_session_id: this.heartbeatSessionId,
          event_sequence_number: n,
          client_performance_memory: 0,
          accessibility_features: 524544,
          rendered_locale: 'en-US',
          uptime_app: Math.max(0, Math.floor((track - this.launchTs) / 1000)),
          launch_signature: this.launchSignature,
          client_rtc_state: 'RTC_CONNECTED',
          client_app_state: 'focused',
          client_viewport_width: 1100,
          client_viewport_height: 720,
          ...props,
          client_uuid: this._clientUuid(n - 3),
          client_send_timestamp: now,
        },
      };
    });

    const status = await postTelemetryBatch(
      this.analyticsToken,
      this.userToken,
      this.cookie,
      this.superProps,
      events,
      this.userAgent,
    );
    return { ok: status === 204, info: String(status) };
  }
}

function buildConnEvents(c, o) {
  const part = o.ctx === 'stream' ? { participant_type: 'streamer' } : {};
  const aw = rnd(100, 400), au = rnd(60, 250), cn = rnd(500, 900), ice = rnd(80, 300), rc = rnd(100, 320);
  const total = aw + au + cn + ice + rc + rnd(0, 12);
  return [
    ['voice_connection_connecting', {
      input_device: 'Default', input_device_count: 1, output_device: 'Default', output_device_count: 1,
      camera_device: 'Default', camera_device_count: 1, guild_id: c.guildId, channel_id: c.channelId,
      rtc_connection_id: o.rtc, hostname: o.host || null, connect_count: 1, context: o.ctx, channel_type: 2,
      ...part, is_muted: true, join_voice_id: o.joinId, connection_serial: o.serial, client_rtc_state: o.state,
    }, o.ago[0]],
    ['voice_connection_success', {
      guild_id: c.guildId, channel_id: c.channelId, channel_type: 2, rtc_connection_id: o.rtc, context: o.ctx,
      voice_backend_version: o.backend, rtc_worker_backend_version: RTC_WORKER, hostname: o.host || null,
      port: 19302, protocol: 'webrtc', cloudflare_best_region: null, connect_time: total, connect_count: 1,
      audio_subsystem: 'standard', audio_layer: '', automatic_audio_subsystem: true, media_session_id: o.msid,
      ...part, join_voice_id: o.joinId, is_camera_enabled: false, video_supported: true,
      state_awaiting_endpoint_ms: aw, state_authenticating_ms: au, state_connecting_ms: cn, state_disconnected_ms: 0,
      state_ice_checking_ms: ice, state_no_route_ms: 0, state_rtc_connecting_ms: rc, state_rtc_disconnected_ms: 0,
    }, o.ago[1]],
    ['voice_connection_ttc_collected', {
      rtc_connection_id: o.rtc, hostname: o.host || null, time_1_creation_to_connect: aw, time_2_media_engine_connect: rnd(5, 20),
      time_5_scheduling_connected_callback: null, time_6_state_connected_to_end_measure: null, connect_count: 1,
      rtc_connecting_native_connect: null, rtc_connecting_native_codecs: null, rtc_connecting_native_crypto_modes: null,
      select_protocol_duration_ms: rnd(70, 180),
    }, o.ago[2]],
  ];
}

function buildDaveEvent(c, roster, sinceMs) {
  return ['secure_frames_transition', {
    guild_id: c.guildId, channel_id: c.channelId, channel_type: 2, rtc_connection_id: c.srtc, context: 'stream',
    voice_backend_version: backendFor(c.streamHost), rtc_worker_backend_version: RTC_WORKER,
    media_session_id: c.streamMsid, parent_media_session_id: c.voiceMsid, sender_user_id: c.userId,
    transition_id: 0, protocol_version: 1, start_to_init_duration: rnd(600, 1200), init_duration: rnd(8, 25),
    last_proposals_duration: rnd(15, 45), total_proposals_size: 250 * roster, total_commit_welcome_size: 580 * roster,
    commit_wait_duration: rnd(25, 70), commit_duration: rnd(2, 8), commit_size: 100 * roster + 3, commit_error: false,
    active_transition_count: 1, time_since_creation: sinceMs, users_added_count: roster, users_removed_count: 0,
    roster_size_after: roster, alone_wait_duration: 0, time_to_dave_group_excluding_wait: sinceMs + rnd(800, 1300),
    client_app_state: 'unfocused',
  }];
}

function buildStartedEvents(c) {
  const base = { guild_id: c.guildId, channel_id: c.channelId, channel_type: 2 };
  const vrtc = crypto.randomUUID();
  const joinId = crypto.randomUUID();
  c.srtc = crypto.randomUUID();
  const vback = backendFor(c.voiceHost);
  const sback = backendFor(c.streamHost);
  const vsc = c.voiceStates || 1;
  const ut = c.userPremiumTier || 0;
  const vconn = buildConnEvents(c, {
    rtc: vrtc, ctx: 'default', host: c.voiceHost, msid: c.voiceMsid, joinId, serial: 0,
    backend: vback, state: 'AWAITING_ENDPOINT', ago: [8818, 7304, 7304],
  });
  const sconn = buildConnEvents(c, {
    rtc: c.srtc, ctx: 'stream', host: c.streamHost, msid: c.streamMsid, joinId: null, serial: 1,
    backend: sback, state: 'RTC_CONNECTED', ago: [1055, 0, 0],
  });
  const settings = (ago) => ['stream_settings_update', {
    user_premium_tier: ut, guild_premium_tier: c.guildTier || 0, stream_quality_user_premium_tier: ut ? 1 : 0,
    stream_quality_guild_premium_tier: 2, stream_quality_preset: 3, stream_quality_resolution: c.height,
    stream_quality_frame_rate: c.fps, soundshare_enabled: !!c.withAudio, stream_drawing_enabled: true,
  }, ago];

  return [
    ['join_voice_channel', {
      location: null, channel_id: c.channelId, channel_type: 2, channel_bitrate: c.bitrate || 64000,
      guild_id: c.guildId, game_name: '', game_platform: null, was_moved: false,
      join_voice_id: joinId, custom_status_count: 0, voice_state_count: vsc, video_stream_count: 0, video_enabled: false,
      client_rtc_state: 'DISCONNECTED',
    }, 9264],
    ...vconn.slice(0, 1),
    ['media_session_joined', {
      ...base, rtc_connection_id: vrtc, context: 'default', voice_backend_version: vback,
      rtc_worker_backend_version: RTC_WORKER, media_session_id: c.voiceMsid, client_rtc_state: 'RTC_CONNECTING',
    }, 7594],
    ...vconn.slice(1),
    settings(4528),
    settings(1732),
    ['video_input_toggled', {
      video_input_type: 'screen', video_toggle_source: 'app', enabled_inputs: ['screen'], preview_enabled: true,
      video_input_resolution: c.height, video_input_frame_rate: c.fps,
      soundshare_session: null, share_game_name: null, share_game_id: null, quality_preset: 3,
      game_platform: null, game_name: null, game_exe_name: null, game_id: null,
      channel_id: c.channelId, channel_type: 2, guild_id: c.guildId,
      media_session_id: c.voiceMsid, voice_state_count: vsc, video_stream_count: 0, video_enabled: false,
    }, 1689],
    ['video_layout_toggled', {
      video_layout: 'pip', channel_id: c.channelId, channel_type: 2, guild_id: c.guildId,
      media_session_id: c.voiceMsid, voice_state_count: vsc, video_stream_count: 0, video_enabled: false,
      game_name: null, game_id: null,
    }, 1689],
    ...sconn.slice(0, 1),
    ['media_session_joined', {
      ...base, rtc_connection_id: c.srtc, context: 'stream', voice_backend_version: sback,
      rtc_worker_backend_version: RTC_WORKER, media_session_id: c.streamMsid, parent_media_session_id: c.voiceMsid,
    }, 117],
    ['video_stream_started', {
      channel_id: c.channelId, rtc_connection_id: c.srtc,
      media_session_id: c.streamMsid, parent_media_session_id: c.voiceMsid, sender_user_id: c.userId,
      context: 'stream', guild_id: c.guildId,
      stream_region: c.streamRegion || regionOf(c.streamHost) || regionOf(c.voiceHost),
      stream_source_type: 'window', guild_region: regionOf(c.voiceHost),
      participant_type: 'streamer', video_layout: 'theatre', client_event_source: 'APP',
      voice_backend_version: sback, rtc_worker_backend_version: RTC_WORKER,
      video_input_resolution: c.height, video_input_frame_rate: c.fps,
      soundshare_session: null, share_game_name: null, share_game_id: null, quality_preset: 3,
      connection_type: 'unknown', effective_connection_speed: 'unknown', source_location_stack: ['rtc panel'],
    }, 106],
    ...sconn.slice(1),
  ];
}

function buildEndedEvent(c, seconds) {
  const dur = Math.max(1, Math.round(seconds));
  const enc = Math.max(dur - 1, 0);
  const slow = Math.max(dur - 5, 0);
  const f = c.fps;
  const jit = (x, lo, hi) => +(x * (lo + Math.random() * (hi - lo))).toFixed(3);
  const underF = (n) => (n > f ? slow : n === f ? Math.round(slow * 0.8) : 0);
  const major = c.width, minor = c.height;
  const tgt = c.bitrateTarget, tmax = c.bitrateMax;
  const frames = Math.max(0, Math.round(f * enc * 0.998));
  return ['video_stream_ended', {
    codec_asymmetric_session: false,
    codec_h264_encode_duration_sec: enc,
    ...zeros([
      'codec_h265_encode_duration_sec', 'codec_vp8_encode_duration_sec', 'codec_vp9_encode_duration_sec',
      'codec_av1_encode_duration_sec', 'codec_unknown_encode_duration_sec',
      'duration_connection_type_wifi', 'duration_connection_type_cellular', 'duration_connection_type_ethernet',
      'duration_connection_type_bluetooth', 'duration_connection_type_other',
    ]),
    duration_connection_type_unknown: enc,
    duration_connection_type_none: 0,
    ...zeros(['duration_effective_connection_speed_2g', 'duration_effective_connection_speed_3g', 'duration_effective_connection_speed_4g', 'duration_effective_connection_speed_5g']),
    duration_effective_connection_speed_unknown: enc,
    num_layout_changes: 0, duration_layout_fullscreen: 0, duration_layout_theatre: dur + 2,
    ...zeros(['duration_layout_pip', 'duration_layout_popout', 'duration_layout_portrait', 'duration_layout_landscape', 'duration_layout_minimized']),
    target_fps: f, target_resolution_height: c.height, stream_settings_changed: false, num_auto_quality_changes: 0,
    duration: dur, duration_aggregation: enc, duration_stopped_receiving: 0,
    duration_stream_under_8mbps: slow, duration_stream_under_7mbps: slow, duration_stream_under_6mbps: slow,
    duration_stream_under_5mbps: slow, duration_stream_under_4mbps: slow, duration_stream_under_3mbps: slow,
    duration_stream_under_2mbps: slow, duration_stream_under_1_5mbps: slow, duration_stream_under_1mbps: slow,
    duration_stream_under_0_5mbps: slow, duration_stream_at_0mbps: slow,
    duration_fps_under_60: underF(60), duration_fps_under_55: underF(55), duration_fps_under_50: underF(50),
    duration_fps_under_45: underF(45), duration_fps_under_40: underF(40), duration_fps_under_35: underF(35),
    duration_fps_under_30: underF(30), duration_fps_under_25: underF(25), duration_fps_under_20: underF(20),
    duration_fps_under_15: underF(15), duration_fps_under_10: underF(10), duration_fps_under_5: underF(5),
    duration_fps_at_0: 0,
    avg_resolution: minor, avg_minor_resolution: minor, avg_major_resolution: major,
    min_resolution_width: null, min_resolution_height: null,
    duration_resolution_under_720: minor < 720 ? slow : 0,
    duration_resolution_under_480: minor < 480 ? slow : 0,
    duration_resolution_under_360: minor < 360 ? slow : 0,
    num_pauses: 0, duration_paused: 0, duration_zero_receivers: c.zeroRecvSec || 0, duration_video_stopped: 0,
    ...zeros([
      'duration_hq_simulcast_stream_watched', 'duration_lq_simulcast_stream_watched',
      'duration_hq_simulcast_stream_eligible', 'duration_lq_simulcast_stream_eligible',
      'num_quality_changes', 'duration_window_occluded', 'duration_incoming_video_stopped_for_occlusion',
      'num_window_occlusion_changes',
    ]),
    fps_percentile1: jit(f, 0.97, 0.985), fps_percentile5: jit(f, 0.978, 0.99),
    fps_percentile10: jit(f, 0.98, 0.992), fps_percentile25: jit(f, 0.99, 0.996),
    fps_percentile50: jit(f, 0.996, 0.999), fps_percentile75: jit(f, 0.997, 1),
    ...zeros(withPct('bitrate_percentile', [1, 5, 10, 25, 50, 75, 99])),
    ...Object.fromEntries(withPct('resolution_percentile', [1, 5, 10, 25, 50, 75]).map((k) => [k, minor])),
    ...zeros(withPct('inbound_bitrate_estimate_percentile', [1, 5, 10, 25, 50, 75, 99])),
    ...zeros(withPct('local_want_percentile', [1, 5, 10, 25, 50, 75, 90, 95])),
    average_local_want: 0, duration_video_effect: 0, cryptor_max_attempts: 0,
    ...zeros(['ffmpeg', 'dav1d', 'vp8_libvpx', 'electron', 'videotoolbox', 'uncategorized', 'unknown', 'exynos', 'webrtc', 'qualcomm', 'mediatek', 'd3d11videodecoder', 'android'].map((n) => 'duration_decoder_' + n)),
    ...zeros(withPct('client_performance_cpu_percentile', [25, 50, 75, 90, 95]).concat(['client_performance_cpu_mean'])),
    ...zeros(withPct('client_performance_memory_percentile', [25, 50, 75, 90, 95]).concat(['client_performance_memory_min', 'client_performance_memory_max', 'client_performance_memory_mean'])),
    ...zeros(['sender_freeze_count', 'sender_total_freezes_duration', 'sender_total_frames_duration', 'consecutive_static_color_frames_max']),
    avg_bitrate: 0, avg_fps: f, num_bytes: 0, num_packets_lost: 0, num_packets: 0, num_frames: frames,
    ...zeros(['', '_no_output', '_timeout', '_generic', '_fallback', '_parameter', '_other'].map((n) => 'num_frames_codec_error' + n)),
    time_to_first_frame_ms: rnd(900, 1400), num_frames_dropped: 0, num_nacks: 0, num_plis: 0, qp_sum: null, num_keyframes: 1,
    cryptor_passthrough_count: 0, cryptor_success_count: 0, cryptor_failure_count: 0, cryptor_duration: 0, cryptor_attempts: 0,
    cryptor_missing_key_count: 0, cryptor_invalid_nonce_count: 0, cryptor_failure_after_success_count: 0,
    ...zeros(['decode_errors', 'decoder_reboots', 'score_errors', 'frame_drops', 'size_mismatches'].map((n) => 'encoder_quality_' + n)),
    unique_captured_fps: jit(f, 0.99, 0.999),
    target_bitrate_network: tgt,
    ...Object.fromEntries(withPct('target_bitrate_network_percentile', [1, 5, 10, 25, 50, 75, 99]).map((k) => [k, tgt])),
    target_bitrate_max: tmax, outbound_bandwidth_estimate: 0,
    ...Object.fromEntries(withPct('outbound_bandwidth_surplus_percentile', [1, 5, 10, 25, 50, 75, 99]).map((k) => [k, -tgt])),
    ...zeros(['nvidia_cuda', 'nvidia_direct3d', 'nvidia_vulkan', 'openh264', 'videotoolbox', 'amd_direct3d', 'amd_vaapi', 'intel', 'intel_direct3d', 'intel_vaapi', 'vp8_libvpx', 'uncategorized'].map((n) => 'duration_encoder_' + n)),
    ...zeros(['wmf_chrome', 'exynos', 'qualcomm', 'mediatek', 'wmf_sw', 'wmf_hw', 'wmf_direct3d'].map((n) => 'duration_encoder_' + n)),
    duration_encoder_unknown: enc,
    average_encode_time_ms: (rnd(20, 70) / 10).toFixed(1),
    ...nulls(['average_encoder_vmaf_score', ...withPct('encoder_vmaf_score_percentile', [1, 5, 10, 25, 50, 75]), 'average_encoder_psnr_db', ...withPct('encoder_psnr_db_percentile', [1, 5, 10, 25, 50, 75])]),
    average_outbound_want: 100,
    ...nulls(['frames_dropped_rate_limiter', 'frames_dropped_encoder_queue', 'frames_dropped_congestion_window', 'frames_dropped_encoder']),
    ...zeros(['duration_hq_simulcast_stream_encoded', 'duration_lq_simulcast_stream_encoded', 'duration_both_simulcast_streams_encoded', 'duration_fps_bandwidth_limited', 'duration_resolution_bandwidth_limited']),
    ...nulls(withPct('video_entropy_percentile', [1, 5, 10, 25, 50, 75, 99])),
    ...zeros(['attach_requested_count', 'capturing_count', 'capture_stopped_count', 'hooked_count', 'recv_connect_count', 'recv_disconnect_count', 'recv_started_count', 'recv_stopped_count',
      'recv_failed_count', 'recv_format_count', 'send_announce_count', 'send_start_count', 'send_stop_count', 'malformed_trace_count', 'audio_detected_count',
      'state_transition_detached_count', 'state_transition_waiting_count', 'state_transition_attached_count', 'state_transition_started_count', 'state_transition_playing_count',
      'state_transition_silence_count', 'unknown_event_count', 'first_pid', 'last_pid', 'unique_pids'].map((n) => 'soundshare_' + n)),
    soundshare_first_session: null, soundshare_last_session: null,
    channel_id: c.channelId, rtc_connection_id: c.srtc || null, media_session_id: c.streamMsid, parent_media_session_id: c.voiceMsid,
    sender_user_id: c.userId, context: 'stream', guild_id: c.guildId,
    stream_region: c.streamRegion || regionOf(c.streamHost) || regionOf(c.voiceHost), stream_source_type: 'window', guild_region: '',
    participant_type: 'streamer', video_layout: 'theatre', client_event_source: 'APP',
    voice_backend_version: backendFor(c.streamHost), rtc_worker_backend_version: RTC_WORKER,
    clips_enabled: false, clips_buffer_length: 30000, bandwidth_estimation_experiment: null, app_hardware_acceleration_enabled: true,
    channel_type: 2, max_viewers: c.maxViewers || 0, hostname: c.streamHost || null, hardware_enabled: true, device_performance_class: null,
    soundshare_experimental: false, quality_preset: 3, discord_is_elevated: null, reason: 'stream-end',
    sfu_migration: false, sfu_gap_ms: 0, num_sfu_migrations: 0, sfu_address: c.sfuAddress || null,
    client_rtc_state: 'DISCONNECTED',
  }];
}

// ── Hooks isolados no BaseMediaConnection + helpers de Streamer ─────────────────

function cleanupMediaConnection(conn) {
  if (!conn) return;
  if (conn.interval) {
    clearInterval(conn.interval);
    conn.interval = null;
  }
  try { conn._davePendingTransitions?.clear(); } catch { /* ignorar */ }
  try { conn._connectedUsers?.clear(); } catch { /* ignorar */ }
  if (conn._daveSession) {
    try { conn._daveSession.reset?.(); } catch { /* ignorar */ }
    conn._daveSession = null;
  }
  const wrapper = conn._webRtcWrapper;
  if (wrapper) {
    try { wrapper.close?.(); } catch { /* ignorar */ }
    wrapper._webRtcConn = null;
    wrapper._audioTrack = null;
    wrapper._videoTrack = null;
    wrapper._audioPacketizer = null;
    wrapper._videoPacketizer = null;
    wrapper._videoPacer = null;
  }
  if (conn.ws) {
    try { conn.ws = null; } catch { /* ignorar */ }
  }
  try { conn.removeAllListeners?.(); } catch { /* ignorar */ }
}

let baseMediaPatched = false;
function ensureMediaHooks(BaseMediaConnection) {
  if (baseMediaPatched || !BaseMediaConnection?.prototype) return;
  baseMediaPatched = true;

  const origStart = BaseMediaConnection.prototype.start;
  BaseMediaConnection.prototype.start = function patchedStart() {
    if (this._closed) return;
    if (!this.server && this.status?.hasToken) return; // Evita "wss://null" durante transição

    const prevWs = this.ws;
    origStart.call(this);
    const ws = this.ws;
    if (!ws || ws === prevWs || ws._badgeHooked) return;
    ws._badgeHooked = true;

    const streamer = this._streamer;
    const isStreamConn = 'streamKey' in this;
    const kind = isStreamConn ? 'stream' : 'voice';

    ws.addEventListener('message', (ev) => {
      if (typeof ev.data !== 'string') return;
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      const d = msg.d || {};
      const state = streamer?._badgeState;
      if (!state) return;

      if (msg.op === 4 && d.media_session_id) {
        state.msid[kind] = String(d.media_session_id);
      } else if (msg.op === 15) {
        const total = Object.values(d.pixelCounts || {}).reduce((a, b) => a + Number(b || 0), 0);
        if (state.pixels[kind] !== total) {
          state.pixels[kind] = total;
          console.log(`[streamBadgeRunner] [${kind}] servidor reportou demanda de pixels de viewers: ${total}`);
        }
      }
    });

    ws.addEventListener('close', () => {
      if (this._closed) cleanupMediaConnection(this);
    });
  };

  if (typeof BaseMediaConnection.prototype.stop === 'function') {
    const origStop = BaseMediaConnection.prototype.stop;
    BaseMediaConnection.prototype.stop = function patchedStop() {
      try {
        origStop.call(this);
      } finally {
        cleanupMediaConnection(this);
      }
    };
  }

  if (typeof BaseMediaConnection.prototype.setSession === 'function') {
    const origSetSession = BaseMediaConnection.prototype.setSession;
    BaseMediaConnection.prototype.setSession = function patchedSetSession(id) {
      if (this.session_id && id && id !== this.session_id) return;
      return origSetSession.call(this, id);
    };
  }

  if (typeof BaseMediaConnection.prototype.handleBinaryMessages === 'function') {
    const origHandleBinary = BaseMediaConnection.prototype.handleBinaryMessages;
    BaseMediaConnection.prototype.handleBinaryMessages = function patchedHandleBinary(msg) {
      try {
        return origHandleBinary.call(this, msg);
      } catch (err) {
        this._loggerDave?.debug?.('MLS binary errored', err);
        if (this._daveSession && !this._closed) {
          try { this.initDave(); } catch { /* ignorar */ }
        }
      }
    };
  }
}

function clearStreamerVoiceListeners(streamer) {
  if (!streamer?._gatewayEmitter) return;
  streamer._gatewayEmitter.removeAllListeners('VOICE_STATE_UPDATE');
  streamer._gatewayEmitter.removeAllListeners('VOICE_SERVER_UPDATE');
}

function withTimeout(promise, ms, label) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(label)), ms);
    if (timer.unref) timer.unref();
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

async function safeJoinVoice(streamer, guildId, channelId, session) {
  session.isConnectingVoice = true;
  try {
    if (streamer.voiceConnection) {
      try { streamer.voiceConnection.stop(); } catch { /* ignorar */ }
      streamer._voiceConnection = undefined;
    }
    clearStreamerVoiceListeners(streamer);
    try {
      return await withTimeout(streamer.joinVoice(guildId, channelId), JOIN_VOICE_TIMEOUT_MS, 'Timeout ao entrar em voz');
    } catch (firstErr) {
      if (session.cancelled) throw firstErr;
      // Caso Discord tenha mantido voice state preso e não reemitido VOICE_SERVER_UPDATE, reseta sob isReconnecting
      clearStreamerVoiceListeners(streamer);
      session.isReconnecting = true;
      try { streamer.leaveVoice(); } catch { /* ignorar */ }
      await sleep(1500);
      if (session.cancelled) throw firstErr;
      return await withTimeout(streamer.joinVoice(guildId, channelId), JOIN_VOICE_TIMEOUT_MS, 'Timeout ao entrar em voz (retry)');
    }
  } finally {
    session.isReconnecting = false;
    session.isConnectingVoice = false;
  }
}

// ── Preview Thumbnail (POST /streams/{key}/preview) ─────────────────────────────

function grabPreviewJpeg() {
  return new Promise((resolve) => {
    const vf = `setpts=PTS+${(Math.random() * 14).toFixed(2)}/TB,scale=320:-2`;
    const args = [
      '-hide_banner', '-loglevel', 'error',
      '-f', 'lavfi', '-i', `testsrc2=size=${STREAM_CFG.width}x${STREAM_CFG.height}:rate=1`,
      '-frames:v', '1', '-vf', vf, '-f', 'image2', '-c:v', 'mjpeg', 'pipe:1',
    ];
    execFile(resolvedFfmpegPath, args, { encoding: 'buffer', maxBuffer: 4 * 1024 * 1024, timeout: 15000, windowsHide: true }, (err, stdout) => {
      resolve(err ? null : stdout);
    });
  });
}

async function runPreviewLoop(token, superProps, userAgent, streamKey, isAlive) {
  const url = `https://discord.com/api/v9/streams/${encodeURIComponent(streamKey)}/preview`;
  const headers = makeHttpHeaders(token, superProps, userAgent);

  for (let i = 0; i < 8; i++) {
    if (!isAlive()) return;
    await sleep(1000);
  }

  let misses = 0;
  while (isAlive()) {
    const jpg = await grabPreviewJpeg();
    if (!jpg || !jpg.length) {
      if (++misses >= 3) return;
      await sleep(30000);
      continue;
    }
    misses = 0;
    const thumbnail = 'data:image/jpeg;base64,' + jpg.toString('base64');
    await httpRequest('POST', url, headers, { thumbnail }).catch(() => {});

    const steps = Math.floor(STREAM_CFG.previewEveryMs / 1000);
    for (let i = 0; i < steps; i++) {
      if (!isAlive()) return;
      await sleep(1000);
    }
  }
}

// ── Gateway base para Viewer e Streamer (Gateway + Heartbeat + RESUME) ─────────

class BaseGateway extends EventEmitter {
  constructor(token, guildId, channelId, tag) {
    super();
    this.token = token;
    this.guildId = guildId;
    this.channelId = channelId;
    this.tag = tag;
    this._relevantEvents = RELEVANT_EVENTS;

    this.ws = null;
    this.sessionId = '';
    this.userId = '';
    this.sequence = null;
    this.resumeUrl = null;
    this.canResume = false;
    this.clientProps = null;

    this.heartbeatInterval = 41250;
    this.heartbeatTimer = null;
    this.firstHeartbeatTimer = null;
    this.heartbeatAck = true;

    this.ready = false;
    this.destroyed = false;
    this.fatal = false;
    this.fatalCode = null;
    this.inVoice = false;

    this.selfMute = true;
    this.selfDeaf = false; // Watcher precisa self_deaf: false para receber mídia do SFU

    this.reconnectTimer = null;
    this.reconnectAttempts = 0;
    this._readyTimer = null;
    this._voiceLostTimer = null;
    this._initial = null;
    this._initialTimer = null;

    this.onVoiceDisconnect = null;
    this.onFatal = null;
  }

  get alive() { return !this.destroyed && !this.fatal; }
  _log(...args) { console.log(`[${this.tag}]`, ...args); }
  _warn(...args) { console.warn(`[${this.tag}]`, ...args); }
  _isRelevantEvent(t) { return this._relevantEvents.has(t); }

  async connect() {
    if (!this.clientProps) {
      const { props } = await buildSuperProperties(crypto.randomUUID(), crypto.randomUUID());
      this.clientProps = props;
    }
    return new Promise((resolve, reject) => {
      this._initial = { resolve, reject, done: false };
      this._initialTimer = setTimeout(() => {
        this._settleInitial(new Error('Timeout ao conectar ao Gateway'));
        this.destroy(false);
      }, CONNECT_TIMEOUT_MS);
      if (this._initialTimer.unref) this._initialTimer.unref();
      this._openSocket();
    });
  }

  _settleInitial(err, value) {
    const i = this._initial;
    if (!i || i.done) return;
    i.done = true;
    clearTimeout(this._initialTimer);
    this._initialTimer = null;
    if (err) i.reject(err); else i.resolve(value);
  }

  _openSocket() {
    if (this.destroyed || this.fatal) return;
    this._detachSocket();

    const resuming = this.canResume && !!this.sessionId && this.sequence !== null;
    const url = resuming && this.resumeUrl ? `${this.resumeUrl}/?v=9&encoding=json` : GATEWAY_URL;

    let ws;
    try {
      ws = new WebSocket(url, { origin: ORIGIN });
    } catch (err) {
      this._warn(`Falha ao criar WebSocket: ${err.message}`);
      this._scheduleReconnect(0);
      return;
    }
    this.ws = ws;
    this.ready = false;

    this._readyTimer = setTimeout(() => {
      if (!this.ready && this.ws === ws) {
        this._warn('Gateway não ficou pronto a tempo, derrubando socket.');
        try { ws.terminate(); } catch { /* ignorar */ }
      }
    }, CONNECT_TIMEOUT_MS);
    if (this._readyTimer.unref) this._readyTimer.unref();

    ws.on('open', () => this._log(resuming ? 'Conectado ao Gateway (RESUME).' : 'Conectado ao Gateway.'));
    ws.on('message', (raw) => { if (this.ws === ws) this._onRaw(raw); });
    ws.on('close', (code, reason) => { if (this.ws === ws) this._onClose(code, reason ? reason.toString() : ''); });
    ws.on('error', (err) => this._warn('Gateway error:', err.message));
  }

  _detachSocket() {
    this._stopHeartbeat();
    clearTimeout(this._readyTimer);
    this._readyTimer = null;
    const old = this.ws;
    this.ws = null;
    if (old) {
      try {
        old.removeAllListeners?.();
        old.on?.('error', () => {});
        old.terminate();
      } catch { /* ignorar */ }
    }
  }

  _onRaw(raw) {
    const head = Buffer.isBuffer(raw) ? raw.toString('utf8', 0, 120) : String(raw).slice(0, 120);
    const m = RAW_DISPATCH_RE.exec(head);
    if (m) {
      this.sequence = Number(m[2]);
      if (!this._isRelevantEvent(m[1])) return;
    }

    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    if (msg.s !== null && msg.s !== undefined) this.sequence = msg.s;
    if (msg.op === 0 && !this._isRelevantEvent(msg.t)) return;

    switch (msg.op) {
      case 10:
        this.heartbeatInterval = msg.d.heartbeat_interval;
        this._startHeartbeat();
        if (this.canResume && this.sessionId && this.sequence !== null) {
          this._send({ op: 6, d: { token: this.token, session_id: this.sessionId, seq: this.sequence } });
        } else {
          this.sessionId = '';
          this._identify();
        }
        break;
      case 11:
        this.heartbeatAck = true;
        break;
      case 0:
        this._onDispatch(msg);
        break;
      case 1:
        this._sendHeartbeat();
        break;
      case 7:
        this._reconnect('Gateway pediu reconexão (op 7)', true);
        break;
      case 9: {
        const resumable = !!msg.d;
        if (!resumable) { this.sessionId = ''; this.sequence = null; }
        this._reconnect(`Sessão inválida (op 9, resumable=${resumable})`, resumable, 1000 + Math.random() * 4000);
        break;
      }
    }
  }

  _onDispatch(msg) {
    switch (msg.t) {
      case 'READY':
        this.sessionId = msg.d.session_id;
        this.userId = msg.d.user?.id || this.userId;
        this.resumeUrl = msg.d.resume_gateway_url || null;
        this.ready = true;
        this.canResume = true;
        this.reconnectAttempts = 0;
        this.inVoice = false;
        clearTimeout(this._readyTimer);
        this._log(`READY — userId=${this.userId} sessionId=${this.sessionId}`);
        this._onReady(msg.d);
        break;
      case 'RESUMED':
        this.ready = true;
        this.reconnectAttempts = 0;
        clearTimeout(this._readyTimer);
        this._log('RESUMED — sessão retomada.');
        this._onResumed();
        break;
      default:
        this._handleEvent(msg);
    }
  }

  _onReady() {}
  _onResumed() {}
  _handleEvent() {}
  _onVoiceConfirmed() {}
  _beforeClose() {}

  _onClose(code, reason) {
    this._log(`Gateway fechou: code=${code} reason=${reason}`);
    this._stopHeartbeat();
    clearTimeout(this._readyTimer);
    this.ws = null;
    this.ready = false;
    if (this.destroyed) return;

    const fatal = FATAL_CLOSE_CODES.has(code);
    if (this._initial && !this._initial.done) {
      if (fatal) { this.fatal = true; this.fatalCode = code; }
      this._settleInitial(new Error(`Gateway fechou antes de concluir (code=${code})`));
      this.destroy(false);
      return;
    }

    if (fatal) {
      this.fatal = true;
      this.fatalCode = code;
      this._clearTimers();
      try { this.emit('shardDisconnect', { code, reason }); } catch { /* ignorar */ }
      if (typeof this.onFatal === 'function') {
        try { this.onFatal(code, reason); } catch { /* ignorar */ }
      }
      return;
    }

    if (NO_RESUME_CLOSE_CODES.has(code)) {
      this.canResume = false;
      this.sessionId = '';
      this.sequence = null;
    } else {
      this.canResume = !!this.sessionId;
    }
    this._scheduleReconnect(0);
  }

  _reconnect(reason, resume, delay = 0) {
    if (this.destroyed || this.fatal) return;
    this.canResume = !!resume && !!this.sessionId && this.sequence !== null;
    this.ready = false;
    this._stopHeartbeat();
    clearTimeout(this._readyTimer);
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try { ws.close(4000); } catch { /* ignorar */ }
      const t = setTimeout(() => { try { ws.terminate(); } catch { /* ignorar */ } }, 2000);
      if (t.unref) t.unref();
    }
    this._scheduleReconnect(delay);
  }

  _scheduleReconnect(delay) {
    if (this.reconnectTimer || this.destroyed || this.fatal) return;
    const exp = this.reconnectAttempts === 0 ? 0 : Math.min(60000, 2000 * 2 ** (this.reconnectAttempts - 1));
    const wait = Math.max(delay, exp) + Math.floor(Math.random() * 1500);
    this.reconnectAttempts++;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this._openSocket();
    }, wait);
  }

  _identify() {
    this._send({
      op: 2,
      d: {
        token: this.token,
        capabilities: 16381,
        properties: this.clientProps,
        presence: { status: 'online', since: 0, activities: [], afk: false },
        compress: false,
        client_state: { guild_versions: {} },
      },
    });
  }

  _startHeartbeat() {
    this._stopHeartbeat();
    this.heartbeatAck = true;
    const firstDelay = Math.floor(Math.random() * this.heartbeatInterval);
    this.firstHeartbeatTimer = setTimeout(() => {
      this.firstHeartbeatTimer = null;
      this._beat();
      this.heartbeatTimer = setInterval(() => this._beat(), this.heartbeatInterval);
    }, firstDelay);
  }

  _beat() {
    if (!this.heartbeatAck) {
      this._warn('Heartbeat sem ACK, reconectando...');
      this._reconnect('heartbeat sem ACK', true);
      return;
    }
    this._sendHeartbeat();
  }

  _stopHeartbeat() {
    if (this.firstHeartbeatTimer) { clearTimeout(this.firstHeartbeatTimer); this.firstHeartbeatTimer = null; }
    if (this.heartbeatTimer) { clearInterval(this.heartbeatTimer); this.heartbeatTimer = null; }
  }

  _sendHeartbeat() {
    this.heartbeatAck = false;
    this._send({ op: 1, d: this.sequence });
  }

  _send(data) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(data));
      return true;
    }
    return false;
  }

  _joinVoiceChannel() {
    this._send({
      op: 4,
      d: {
        guild_id: this.guildId,
        channel_id: this.channelId,
        self_mute: this.selfMute,
        self_deaf: this.selfDeaf,
        self_video: false,
      },
    });
  }

  _leaveVoiceChannel() {
    this._send({
      op: 4,
      d: {
        guild_id: this.guildId,
        channel_id: null,
        self_mute: true,
        self_deaf: false,
        self_video: false,
      },
    });
  }

  _handleOwnVoiceState(d) {
    const sameSession = !d.session_id || !this.sessionId || d.session_id === this.sessionId;
    if (!sameSession) {
      if (d.channel_id) {
        this.inVoice = false;
        this._startVoiceLostTimer('outra sessão assumiu a call');
      }
      return;
    }

    if (d.channel_id === this.channelId) {
      this._cancelVoiceLostTimer();
      const first = !this.inVoice;
      this.inVoice = true;
      if (first) this._log('Entrou no canal de voz.');
      this._onVoiceConfirmed(first);
    } else {
      this.inVoice = false;
      this._startVoiceLostTimer('saiu do canal de voz');
    }
  }

  _startVoiceLostTimer(reason) {
    if (this._voiceLostTimer || this.destroyed) return;
    this._voiceLostTimer = setTimeout(() => {
      this._voiceLostTimer = null;
      if (this.destroyed || this.inVoice || !this.ready) return;
      this._log(`Desconectado do canal de voz (${reason}).`);
      if (typeof this.onVoiceDisconnect === 'function') this.onVoiceDisconnect();
    }, VOICE_LOST_GRACE_MS);
  }

  _cancelVoiceLostTimer() {
    if (this._voiceLostTimer) {
      clearTimeout(this._voiceLostTimer);
      this._voiceLostTimer = null;
    }
  }

  _clearTimers() {
    this._stopHeartbeat();
    clearTimeout(this._readyTimer);
    this._readyTimer = null;
    clearTimeout(this._initialTimer);
    this._initialTimer = null;
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    this._cancelVoiceLostTimer();
  }

  isReady() {
    return this.alive && this.ready;
  }

  destroy(leaveVoice = true) {
    if (this.destroyed) return;
    this.destroyed = true;
    this.ready = false;
    this._clearTimers();
    this._settleInitial(new Error('Gateway destruído'));
    this._beforeClose(leaveVoice);
    if (leaveVoice) this._leaveVoiceChannel();

    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        ws.removeAllListeners?.();
        ws.on?.('error', () => {});
        ws.close(leaveVoice ? 1000 : 4000);
      } catch {
        try { ws.terminate(); } catch { /* ignorar */ }
      }
      const t = setTimeout(() => { try { ws.terminate(); } catch { /* ignorar */ } }, 3000);
      if (t.unref) t.unref();
    }
    this.removeAllListeners();
  }
}

// ── WatcherVoiceLink — Voice WS v8 + UDP Discovery + DAVE MLS (@snazzah/davey) ──
// Porta fielmente Watcher/watcher_voice.py para o viewer em Node.js.

class WatcherVoiceLink {
  constructor({ label, endpoint, serverId, userId, sessionId, token, groupId, keypair, video = false, keepPort = true, channelId = null }) {
    this.label = label;
    this.endpoint = String(endpoint || '').replace(/^wss:\/\//, '');
    this.serverId = String(serverId);
    this.userId = String(userId);
    this.sessionId = String(sessionId);
    this.token = token;
    this.groupId = String(groupId);
    this.keypair = keypair;
    this.video = video;
    this.keepPort = keepPort;
    this.channelId = channelId ? String(channelId) : null;

    this.ws = null;
    this.udpSocket = null;
    this.seqAck = -1;
    this.ssrc = 0;
    this.voiceIp = '';
    this.voicePort = 0;
    this.mode = '';

    this.heartbeatTimer = null;
    this.keepaliveTimer = null;
    this.lastAck = Date.now();
    this._keepaliveCounter = 0n;

    this.dave = null;
    this.daveVersion = 0;
    this.pendingTransitions = new Map();
    this.connectedUsers = new Set(this.userId ? [this.userId] : []);
    this.mlsFailures = 0;

    this.ready = false;
    this.daveReady = false;
    this.closed = false;
    this.closedCode = null;
    this.destroyed = false;

    this.onClosed = null;
  }

  _log(...args) { console.log(`[WatcherVoice:${this.label}]`, ...args); }

  _url() {
    const clean = this.endpoint.replace(/\/.*$/, '');
    const idx = clean.indexOf(':');
    const host = idx === -1 ? clean : clean.slice(0, idx);
    const port = idx === -1 ? '' : clean.slice(idx + 1);
    // Cascade de versões Voice Gateway: cada falha (connect 404 / close 1006 / timeout)
    // incrementa _vIdx pra próxima tentativa testar outra versão.
    // v=8 exige DAVE (@snazzah/davey). v=7 é estável sem DAVE. v=4/5 legacy.
    const versions = [7, 8, 5, 4];
    const v = versions[(this._vIdx || 0) % versions.length];
    if (this.keepPort && port && port !== '80' && port !== '443') {
      return `wss://${host}:${port}/?v=${v}`;
    }
    return `wss://${host}/?v=${v}`;
  }

  async connect() {
    if (this.destroyed) throw new Error('VoiceLink destruído');
    // Cascade de versões: 4 tentativas (v=7,8,5,4). Se uma falha com 404/404-like,
    // incrementa _vIdx e tenta de novo até alguma versão responder.
    this._vIdx = this._vIdx || 0;
    const maxTries = 4;
    for (let attempt = 0; attempt < maxTries; attempt++) {
      try {
        await this._connectOnce();
        return;
      } catch (err) {
        const msg = String(err && err.message || err);
        // Só cascata em erro de versão (404, protocol error, 1002). Outros erros param.
        if (!/404|protocol|Unexpected server response|1002/i.test(msg) || attempt + 1 >= maxTries) throw err;
        this._vIdx++;
      }
    }
  }

  _connectOnce() {
    return new Promise((resolve, reject) => {
      if (this.destroyed) return reject(new Error('VoiceLink destruído'));

      const url = this._url();
      let ws;
      try {
        ws = new WebSocket(url);
      } catch (err) {
        return reject(err);
      }
      ws.binaryType = 'nodebuffer';
      this.ws = ws;

      let settled = false;
      const settle = (err) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (err) reject(err); else resolve();
      };

      const timer = setTimeout(() => {
        settle(new Error(`WatcherVoiceLink (${this.label}) timeout`));
        this.destroy();
      }, 15000);

      ws.on('open', () => {
        const d = {
          server_id: this.serverId,
          user_id: this.userId,
          session_id: this.sessionId,
          token: this.token,
          max_dave_protocol_version: davey.DAVE_PROTOCOL_VERSION ?? 1,
        };
        if (this.channelId) d.channel_id = this.channelId;
        if (this.video) {
          d.video = true;
          d.streams = [{ type: 'screen', rid: '100', quality: 100 }];
        }
        this._sendJson(0, d);
      });

      ws.on('message', async (raw, isBinary) => {
        if (this.destroyed || this.ws !== ws) return;
        if (isBinary || (Buffer.isBuffer(raw) && !isLikelyJson(raw))) {
          await this._onBinary(Buffer.isBuffer(raw) ? raw : Buffer.from(raw));
        } else {
          let msg;
          try { msg = JSON.parse(raw.toString('utf8')); } catch { return; }
          await this._onText(msg, settle);
        }
      });

      ws.on('close', (code) => {
        this.closed = true;
        this.closedCode = code;
        this._stopTimers();
        this._closeUdp();
        settle(new Error(`VoiceLink (${this.label}) fechou: ${code}`));
        if (typeof this.onClosed === 'function' && !this.destroyed) {
          this.onClosed(code);
        }
      });

      ws.on('error', (err) => {
        settle(err);
      });
    });
  }

  _sendJson(op, d) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      try { this.ws.send(JSON.stringify({ op, d })); } catch { /* ignorar */ }
    }
  }

  _sendBinary(op, payload) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      try {
        const out = Buffer.allocUnsafe(payload.length + 1);
        out.writeUInt8(op, 0);
        payload.copy(out, 1);
        this.ws.send(out);
      } catch { /* ignorar */ }
    }
  }

  async _onText(msg, settle) {
    const op = msg.op;
    const d = msg.d || {};
    if (msg.seq !== undefined && msg.seq !== null) this.seqAck = msg.seq;

    switch (op) {
      case 8: { // Hello
        const interval = Math.min(Number(d.heartbeat_interval) || 5000, 5000);
        this.lastAck = Date.now();
        this._startHeartbeat(interval);
        break;
      }
      case 6: // Heartbeat ACK
        this.lastAck = Date.now();
        break;
      case 2: // Ready
        await this._onReady(d);
        break;
      case 4: // Session Description
        this.mode = d.mode || this.mode;
        this.daveVersion = Number(d.dave_protocol_version) || 0;
        this.ready = true;
        if (this.daveVersion > 0) {
          this._reinitDave();
        } else {
          this.daveReady = true;
        }
        settle(null);
        break;
      case 11: // CLIENTS_CONNECT
        if (Array.isArray(d.user_ids)) {
          for (const id of d.user_ids) this.connectedUsers.add(String(id));
        }
        break;
      case 13: // CLIENT_DISCONNECT
        if (d.user_id) this.connectedUsers.delete(String(d.user_id));
        break;
      case 21: { // DAVE prepare transition
        const tid = d.transition_id;
        const proto = Number(d.protocol_version) || 0;
        this.pendingTransitions.set(tid, proto);
        if (this.dave) this.dave.prepareTransition(tid, proto);
        if (tid === 0) {
          this._daveExecute(0);
        } else {
          if (proto === 0 && this.dave) this.dave.setPassthroughMode(true, 120);
          this._sendJson(23, { transition_id: tid });
        }
        break;
      }
      case 22: // DAVE execute transition
        this._daveExecute(d.transition_id);
        break;
      case 24: // DAVE prepare epoch
        if (d.epoch === 1) {
          this.daveVersion = Number(d.protocol_version) || this.daveVersion;
          this._reinitDave();
        }
        break;
    }
  }

  async _onReady(d) {
    this.ssrc = d.ssrc || 0;
    this.voiceIp = d.ip || '';
    this.voicePort = d.port || 0;
    const modes = d.modes || [];
    const mode = DAVE_MODES.find((m) => modes.includes(m)) || modes[0] || DAVE_MODES[0];

    const disc = await this._discoverUdp(this.voiceIp, this.voicePort);
    const myIp = disc ? disc.ip : '127.0.0.1';
    const myPort = disc ? disc.port : 10000 + Math.floor(Math.random() * 50000);

    this._sendJson(1, {
      protocol: 'udp',
      address: myIp,
      port: myPort,
      mode,
      data: { address: myIp, port: myPort, mode },
      codecs: [
        { name: 'opus', type: 'audio', priority: 1000, payload_type: 120 },
        { name: 'H264', type: 'video', priority: 1000, payload_type: 101, rtx_payload_type: 102 },
      ],
      rtc_connection_id: crypto.randomUUID(),
      experiments: [],
    });

    this._startUdpKeepalive();
  }

  _discoverUdp(ip, port) {
    return new Promise((resolve) => {
      try {
        const sock = dgram.createSocket('udp4');
        sock.on('error', () => {});
        this.udpSocket = sock;

        const packet = Buffer.alloc(74);
        packet.writeUInt16BE(0x0001, 0);
        packet.writeUInt16BE(70, 2);
        packet.writeUInt32BE(this.ssrc >>> 0, 4);

        const sendProbe = () => {
          if (this.destroyed || this.udpSocket !== sock) return;
          sock.send(packet, port, ip, () => {});
        };

        sendProbe();
        const retryTimer = setInterval(sendProbe, 1200);
        const failTimer = setTimeout(() => {
          clearInterval(retryTimer);
          resolve(null);
        }, 5000);

        sock.once('message', (data) => {
          clearInterval(retryTimer);
          clearTimeout(failTimer);
          if (data.length < 74) return resolve(null);
          const ipEnd = data.indexOf(0, 8);
          const extIp = data.toString('utf8', 8, ipEnd > 8 ? ipEnd : 72);
          const extPort = data.readUInt16BE(72);
          resolve({ ip: extIp, port: extPort });
        });
      } catch {
        resolve(null);
      }
    });
  }

  _startHeartbeat(interval) {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => {
      if (this.destroyed) return;
      if (Date.now() - this.lastAck > Math.max(interval * 4, 20000)) {
        try { this.ws?.close(4000); } catch { /* ignorar */ }
        return;
      }
      this._sendJson(3, { t: Date.now(), seq_ack: this.seqAck });
    }, interval);
  }

  _startUdpKeepalive() {
    if (this.keepaliveTimer) clearInterval(this.keepaliveTimer);
    this.keepaliveTimer = setInterval(() => {
      if (!this.udpSocket || !this.voiceIp || !this.voicePort || this.destroyed) return;
      this._keepaliveCounter += 1n;
      const buf = Buffer.alloc(8);
      buf.writeBigUInt64BE(this._keepaliveCounter, 0);
      try { this.udpSocket.send(buf, this.voicePort, this.voiceIp); } catch { /* ignorar */ }
    }, 5000);
  }

  _reinitDave() {
    if (this.daveVersion > 0) {
      if (!this.dave) {
        this.dave = new davey.DAVESession(this.daveVersion, this.userId, this.groupId, this.keypair);
      } else {
        this.dave.reinit(this.daveVersion, this.userId, this.groupId, this.keypair);
      }
      this._sendBinary(26, this.dave.getSerializedKeyPackage());
    } else if (this.dave) {
      this.dave.reset();
      this.dave.setPassthroughMode(true, 10);
    }
  }

  _daveExecute(tid) {
    if (!this.pendingTransitions.has(tid)) return;
    const oldVer = this.daveVersion;
    this.daveVersion = this.pendingTransitions.get(tid);
    this.pendingTransitions.delete(tid);
    if (this.dave) this.dave.executeTransition(tid);
    if (oldVer !== this.daveVersion && this.daveVersion === 0) {
      this.daveReady = true;
    } else if (this.dave && this.dave.ready) {
      this.daveReady = true;
    }
  }

  _applyMls(fn, tid, what) {
    try {
      fn();
    } catch (err) {
      this.mlsFailures++;
      if (String(err?.message || err).includes('UnexpectedGroupId') || this.mlsFailures >= 3) {
        this._log(`MLS ${what} falhou (${err.message}), reiniciando socket.`);
        try { this.ws?.close(4000); } catch { /* ignorar */ }
        return;
      }
      this._sendJson(31, { transition_id: tid });
      this._reinitDave();
      return;
    }
    this.mlsFailures = 0;
    this.pendingTransitions.set(tid, this.daveVersion);
    this.dave.prepareTransition(tid, this.daveVersion);
    if (tid === 0) {
      this._daveExecute(0);
    } else {
      this._sendJson(23, { transition_id: tid });
    }
  }

  async _onBinary(msg) {
    if (msg.length < 3) return;
    this.seqAck = msg.readUInt16BE(0);
    const op = msg.readUInt8(2);
    if (!this.dave) return;

    try {
      if (op === 25) {
        this.dave.setExternalSender(msg.subarray(3));
      } else if (op === 27) {
        const optype = msg.readUInt8(3) === 0 ? davey.ProposalsOperationType.APPEND : davey.ProposalsOperationType.REVOKE;
        const res = this.dave.processProposals(optype, msg.subarray(4));
        if (res && res.commit) {
          const out = res.welcome ? Buffer.concat([res.commit, res.welcome]) : res.commit;
          this._sendBinary(28, out);
        }
      } else if (op === 29) {
        const tid = msg.readUInt16BE(3);
        this._applyMls(() => this.dave.processCommit(msg.subarray(5)), tid, 'commit');
      } else if (op === 30) {
        const tid = msg.readUInt16BE(3);
        this._applyMls(() => this.dave.processWelcome(msg.subarray(5)), tid, 'welcome');
      }
    } catch (err) {
      this._log(`Erro DAVE op=${op}: ${err.message}`);
    }
  }

  _stopTimers() {
    if (this.heartbeatTimer) { clearInterval(this.heartbeatTimer); this.heartbeatTimer = null; }
    if (this.keepaliveTimer) { clearInterval(this.keepaliveTimer); this.keepaliveTimer = null; }
  }

  _closeUdp() {
    if (this.udpSocket) {
      try { this.udpSocket.close(); } catch { /* ignorar */ }
      this.udpSocket = null;
    }
  }

  destroy() {
    if (this.destroyed) return;
    this.destroyed = true;
    this.closed = true;
    this.onClosed = null;
    this._stopTimers();
    this._closeUdp();
    this.pendingTransitions.clear();
    this.connectedUsers.clear();
    if (this.dave) {
      try { this.dave.reset?.(); } catch { /* ignorar */ }
      this.dave = null;
    }
    if (this.ws) {
      const ws = this.ws;
      this.ws = null;
      try {
        ws.removeAllListeners?.();
        ws.on?.('error', () => {});
        ws.close(1000);
      } catch {
        try { ws.terminate(); } catch { /* ignorar */ }
      }
    }
  }
}

function isLikelyJson(buf) {
  return buf.length > 0 && buf[0] === 0x7b;
}

// ── GatewayViewer — entra na call + abre VoiceLink e StreamLink com DAVE ──────────

class GatewayViewer extends BaseGateway {
  constructor(token, guildId, channelId) {
    super(token, guildId, channelId, 'GatewayViewer');
    this.selfMute = true;
    this.selfDeaf = false;
    this.keypair = davey.generateP256Keypair();

    this.voiceSessionId = '';
    this.mainLink = null;
    this.streamStates = new Map(); // streamerId -> state
    this.getStreamerIds = null;
  }

  _onReady() {
    this._destroyAllLinks();
    this._joinVoiceChannel();
    this._settleInitial(null);
  }

  _onResumed() {
    if (!this.inVoice) this._joinVoiceChannel();
  }

  _handleEvent(msg) {
    const d = msg.d || {};
    if (msg.t === 'VOICE_STATE_UPDATE') {
      if (d.user_id === this.userId) {
        if (d.session_id) this.voiceSessionId = d.session_id;
        this._handleOwnVoiceState(d);
      } else if (d.channel_id === this.channelId && d.self_stream) {
        const ids = this.getStreamerIds ? this.getStreamerIds() : null;
        if (ids && ids.has(d.user_id)) this.watch(d.user_id);
      }
      return;
    }

    if (msg.t === 'VOICE_SERVER_UPDATE' && d.guild_id === this.guildId && d.endpoint) {
      const sid = this.voiceSessionId || this.sessionId;
      if (this.mainLink) this.mainLink.destroy();
      const link = new WatcherVoiceLink({
        label: `main:${this.channelId}`,
        endpoint: d.endpoint,
        serverId: this.guildId,
        userId: this.userId,
        sessionId: sid,
        token: d.token,
        groupId: this.channelId,
        keypair: this.keypair,
        video: false,
      });
      this.mainLink = link;
      link.onClosed = () => {
        if (this.mainLink === link && this.alive && this.inVoice) {
          setTimeout(() => {
            if (this.alive && this.inVoice && this.mainLink === link) this._joinVoiceChannel();
          }, 3000);
        }
      };
      link.connect()
        .then(() => this._log(`Main VoiceLink conectado (DAVE v${link.daveVersion}).`))
        .catch((err) => this._warn(`Main VoiceLink falhou: ${err.message}`));
      return;
    }

    if (msg.t === 'STREAM_CREATE' || msg.t === 'STREAM_SERVER_UPDATE') {
      const streamKey = d.stream_key || '';
      const parts = streamKey.split(':');
      const streamerId = parts[parts.length - 1];
      const st = this.streamStates.get(streamerId);
      if (!st || st.streamKey !== streamKey) return;

      if (msg.t === 'STREAM_CREATE') {
        st.rtcServerId = d.rtc_server_id;
        st.rtcChannelId = d.rtc_channel_id;
      } else if (msg.t === 'STREAM_SERVER_UPDATE') {
        st.streamToken = d.token;
        st.streamEndpoint = d.endpoint;
      }

      if (st.rtcServerId && st.streamToken && st.streamEndpoint) {
        this._connectStreamLink(streamerId, st);
      }
      return;
    }

    if (msg.t === 'STREAM_DELETE') {
      const streamKey = d.stream_key || '';
      const parts = streamKey.split(':');
      const streamerId = parts[parts.length - 1];
      const st = this.streamStates.get(streamerId);
      if (!st || st.streamKey !== streamKey) return;

      if (st.link) { st.link.destroy(); st.link = null; }
      const ids = this.getStreamerIds ? this.getStreamerIds() : null;
      if (ids && ids.has(streamerId) && this.alive && this.inVoice) {
        // Nova stream na rotação começa sempre do groupId primário (rtcChannelId / serverId - 1n)
        st.idx = 0;
        setTimeout(() => {
          if (this.alive && this.inVoice && this.streamStates.has(streamerId)) {
            this._sendWatch(streamerId);
          }
        }, 2500);
      }
    }
  }

  _onVoiceConfirmed(first) {
    if (!first) return;
    const ids = this.getStreamerIds ? this.getStreamerIds() : null;
    if (!ids) return;
    for (const id of ids) this.watch(id);
  }

  watch(streamerId) {
    if (!this.alive || !this.ready || !this.inVoice) return;
    const streamKey = `guild:${this.guildId}:${this.channelId}:${streamerId}`;
    let st = this.streamStates.get(streamerId);
    if (!st) {
      st = { streamKey, idx: 0, lastWatchAt: 0, rtcServerId: null, rtcChannelId: null, streamToken: '', streamEndpoint: '', link: null };
      this.streamStates.set(streamerId, st);
    }
    if (st.link && !st.link.closed) return;
    this._sendWatch(streamerId);
  }

  _sendWatch(streamerId) {
    const st = this.streamStates.get(streamerId);
    if (!st || !this.ready || !this.inVoice) return;
    const now = Date.now();
    if (now - st.lastWatchAt < 3000) return;
    st.lastWatchAt = now;
    st.rtcServerId = null;
    st.rtcChannelId = null;
    st.streamToken = '';
    st.streamEndpoint = '';
    this._send({ op: 20, d: { stream_key: st.streamKey } });
    this._log(`Enviou Stream Watch (op 20) — ${st.streamKey}`);
  }

  _connectStreamLink(streamerId, st) {
    if (st.link) { st.link.destroy(); st.link = null; }
    if (!this.alive || !this.inVoice) return;

    const minusOne = st.rtcServerId && /^\d+$/.test(String(st.rtcServerId))
      ? (BigInt(st.rtcServerId) - 1n).toString()
      : null;
    const rawGroups = [st.rtcChannelId, minusOne, st.rtcServerId].filter(Boolean);
    if (!rawGroups.length && this.channelId) rawGroups.push(this.channelId);
    const groupCandidates = Array.from(new Set(rawGroups));
    const sidCandidates = Array.from(new Set([this.voiceSessionId, this.sessionId].filter(Boolean)));

    const groupId = groupCandidates[st.idx % groupCandidates.length] || this.channelId;
    const sessionId = sidCandidates[Math.floor(st.idx / groupCandidates.length) % sidCandidates.length] || this.sessionId;
    const video = Math.floor(st.idx / (groupCandidates.length * sidCandidates.length)) % 2 === 0;

    const link = new WatcherVoiceLink({
      label: `stream:${streamerId}`,
      endpoint: st.streamEndpoint,
      serverId: st.rtcServerId,
      userId: this.userId,
      sessionId,
      token: st.streamToken,
      groupId,
      keypair: this.keypair,
      video,
      channelId: st.rtcChannelId,
    });
    st.link = link;

    link.onClosed = (code) => {
      if (st.link !== link) return;
      st.link = null;
      const ids = this.getStreamerIds ? this.getStreamerIds() : null;
      if (this.alive && this.inVoice && ids && ids.has(streamerId)) {
        st.idx++;
        const delay = code === 4006 ? 3000 : 2000;
        setTimeout(() => {
          if (this.alive && this.inVoice && this.streamStates.has(streamerId)) {
            this._sendWatch(streamerId);
          }
        }, delay);
      }
    };

    link.connect()
      .then(() => this._log(`StreamLink assistindo ${streamerId} (group=${groupId}, DAVE v${link.daveVersion})!`))
      .catch((err) => {
        this._warn(`StreamLink (${streamerId}) falhou: ${err.message}`);
        if (st.link === link) {
          link.destroy();
          st.link = null;
          st.idx++;
        }
      });
  }

  unwatch(streamerId) {
    const st = this.streamStates.get(streamerId);
    if (!st) return;
    if (st.link) { st.link.destroy(); st.link = null; }
    if (this.ready && st.streamKey) {
      this._send({ op: 19, d: { stream_key: st.streamKey } });
    }
    this.streamStates.delete(streamerId);
  }

  _destroyAllLinks() {
    if (this.mainLink) { this.mainLink.destroy(); this.mainLink = null; }
    for (const st of this.streamStates.values()) {
      if (st.link) { st.link.destroy(); st.link = null; }
    }
    this.streamStates.clear();
  }

  _beforeClose() {
    this._destroyAllLinks();
  }
}

// ── StreamerGateway leve — substitui SelfbotClient sem armazenar caches globais ─

class StreamerGateway extends BaseGateway {
  constructor(token, guildId, channelId, tag = 'StreamerGateway', initialMeta = {}) {
    super(token, guildId, channelId, tag);
    this.user = null;
    this.guildTier = initialMeta.guildTier || 0;
    this.channelBitrate = initialMeta.channelBitrate || 64000;
    this.channelVoiceUsers = new Set();
    this.voiceSessionId = '';
    this.currentVoiceChannelId = null;
    this._guildSynced = false;

    const self = this;
    const membersView = {
      get size() { return self.channelVoiceUsers.size; },
      values() { return Array.from(self.channelVoiceUsers, (id) => ({ id })).values(); },
    };
    this.guilds = {
      cache: new Map([
        [
          guildId,
          {
            id: guildId,
            get premiumTier() { return self.guildTier; },
            channels: {
              cache: new Map([[channelId, { id: channelId, get bitrate() { return self.channelBitrate; }, members: membersView }]]),
            },
          },
        ],
      ]),
    };

    const adapter = new EventEmitter();
    adapter.token = token;
    adapter.guilds = this.guilds;
    adapter.gateway = this;
    Object.defineProperty(adapter, 'user', { get: () => self.user });
    Object.defineProperty(adapter, 'inVoice', { get: () => self.inVoice });
    Object.defineProperty(adapter, 'currentVoiceChannelId', { get: () => self.currentVoiceChannelId });
    Object.defineProperty(adapter, 'voiceSessionId', { get: () => self.voiceSessionId });
    Object.defineProperty(adapter, 'channelVoiceUsers', { get: () => self.channelVoiceUsers });
    adapter.ws = { broadcast: (packet) => self._broadcast(packet) };
    adapter.isReady = () => self.isReady();
    adapter.destroy = () => {
      self.destroy(false);
      adapter.removeAllListeners();
    };
    this.clientAdapter = adapter;
  }

  _isRelevantEvent(t) {
    return RELEVANT_EVENTS.has(t) || (!this._guildSynced && t === 'GUILD_CREATE');
  }

  _ingestGuildSnapshot(g) {
    if (!g || String(g.id) !== String(this.guildId)) return;
    this._guildSynced = true;
    const tier = g.premium_tier ?? g.properties?.premium_tier;
    if (tier !== undefined && tier !== null) this.guildTier = tier;
    if (Array.isArray(g.channels)) {
      const ch = g.channels.find((c) => String(c.id) === String(this.channelId));
      if (ch?.bitrate) this.channelBitrate = ch.bitrate;
    }
    if (Array.isArray(g.voice_states)) {
      this.channelVoiceUsers.clear();
      for (const vs of g.voice_states) {
        if (String(vs.channel_id) === String(this.channelId) && vs.user_id) {
          this.channelVoiceUsers.add(String(vs.user_id));
        }
      }
    }
  }

  _onReady(d) {
    this.user = { id: this.userId, username: d.user?.username || '' };
    this.inVoice = false;
    this.currentVoiceChannelId = null;
    if (Array.isArray(d.guilds)) {
      for (const g of d.guilds) {
        if (String(g.id) === String(this.guildId)) {
          this._ingestGuildSnapshot(g);
          break;
        }
      }
    }
    this._settleInitial(null);
  }

  _onResumed() {
    // Sessão retomada mantendo estado de voz ativo
  }

  _handleEvent(msg) {
    if (msg.t === 'GUILD_CREATE') {
      if (msg.d?.id && String(msg.d.id) === String(this.guildId)) {
        this._ingestGuildSnapshot(msg.d);
      }
      return;
    }

    if (msg.t === 'VOICE_STATE_UPDATE') {
      const d = msg.d || {};
      if (!d.guild_id || String(d.guild_id) === String(this.guildId)) {
        if (d.user_id) {
          const uid = String(d.user_id);
          if (String(d.channel_id || '') === String(this.channelId)) {
            this.channelVoiceUsers.add(uid);
          } else {
            this.channelVoiceUsers.delete(uid);
          }
          if (uid === String(this.userId)) {
            if (d.session_id) this.voiceSessionId = String(d.session_id);
            this.currentVoiceChannelId = d.channel_id ? String(d.channel_id) : null;
            this.inVoice = this.currentVoiceChannelId === String(this.channelId);
          }
        }
      }
    }

    this.clientAdapter.emit('raw', msg);
  }

  _onClose(code, reason) {
    const fatal = FATAL_CLOSE_CODES.has(code);
    if (fatal && !this.destroyed) {
      try { this.clientAdapter.emit('shardDisconnect', { code, reason }); } catch { /* ignorar */ }
    }
    super._onClose(code, reason);
  }

  _broadcast(packet) {
    if (!packet) return false;
    if (packet.op === 4 && packet.d && packet.d.channel_id && packet.d.flags === undefined) {
      packet = { ...packet, d: { ...packet.d, flags: 2 } };
    }
    return this._send(packet);
  }
}

// ── Gerenciador compartilhado de viewers por canal de voz ─────────────────────

function createViewerGateway(entry) {
  const channelId = entry.channelId;
  const gw = new GatewayViewer(entry.viewerToken, entry.guildId, channelId);
  gw.getStreamerIds = () => entry.streaming;
  gw.onVoiceDisconnect = () => handleViewerDisconnected(channelId);
  gw.onFatal = () => handleViewerDisconnected(channelId);
  return gw;
}

async function ensureViewer(viewerToken, guildId, channelId, userId) {
  let entry = activeViewers.get(channelId);
  if (entry) {
    if (entry.pending) {
      const gw = await entry.pending;
      entry.userIds.add(userId);
      return gw;
    }
    if (entry.reconnecting) {
      entry.userIds.add(userId);
      const deadline = Date.now() + 20000;
      while (entry.reconnecting && Date.now() < deadline && activeViewers.get(channelId) === entry) {
        await sleep(500);
      }
      if (entry.reconnecting) throw new Error('Viewer está reconectando');
      if (entry.gateway && entry.gateway.alive && activeViewers.get(channelId) === entry) {
        return entry.gateway;
      }
      entry = activeViewers.get(channelId);
    }
    if (entry && entry.gateway && entry.gateway.alive) {
      entry.userIds.add(userId);
      return entry.gateway;
    }
  }
  if (!entry) {
    entry = {
      gateway: null,
      userIds: new Set(),
      streaming: new Set(),
      viewerUserId: '',
      viewerToken,
      guildId,
      channelId,
      reconnecting: false,
      pending: null,
    };
    activeViewers.set(channelId, entry);
  }

  entry.viewerToken = viewerToken;
  entry.userIds.add(userId);
  const gw = createViewerGateway(entry);
  entry.gateway = gw;
  entry.pending = (async () => {
    await gw.connect();
    entry.viewerUserId = gw.userId;
    return gw;
  })();

  try {
    const result = await entry.pending;
    console.log(`[streamBadgeRunner] Novo viewer conectado no canal ${channelId} (Viewer ID: ${gw.userId})`);
    return result;
  } catch (err) {
    try { gw.destroy(false); } catch { /* ignorar */ }
    entry.userIds.delete(userId);
    entry.streaming.delete(userId);
    if (entry.userIds.size === 0 && activeViewers.get(channelId) === entry) activeViewers.delete(channelId);
    throw err;
  } finally {
    entry.pending = null;
  }
}

function releaseViewer(channelId, userId) {
  const viewerEntry = activeViewers.get(channelId);
  if (!viewerEntry) return;

  viewerEntry.userIds.delete(userId);
  viewerEntry.streaming.delete(userId);
  if (viewerEntry.gateway) viewerEntry.gateway.unwatch(userId);

  if (viewerEntry.userIds.size === 0) {
    console.log(`[streamBadgeRunner] Nenhum streamer restante no canal ${channelId}. Desconectando viewer...`);
    try { if (viewerEntry.gateway) viewerEntry.gateway.destroy(true); } catch { /* ignorar */ }
    activeViewers.delete(channelId);
  }
}

function releaseSessionViewer(session) {
  if (!session || !session.viewerHeld) return;
  session.viewerHeld = false;
  releaseViewer(session.channelId, session.userId);
}

function removeSession(session) {
  if (session?.disconnectTimer) {
    clearTimeout(session.disconnectTimer);
    session.disconnectTimer = null;
  }
  if (activeSessions.get(session.userId) === session) activeSessions.delete(session.userId);
}

function watchViaViewer(channelId, userId) {
  const entry = activeViewers.get(channelId);
  if (!entry) return;
  entry.streaming.add(userId);
  if (entry.gateway && entry.gateway.alive) entry.gateway.watch(userId);
}

async function handleViewerDisconnected(channelId) {
  const viewerEntry = activeViewers.get(channelId);
  if (!viewerEntry || viewerEntry.reconnecting) return;
  viewerEntry.reconnecting = true;

  console.log(`[streamBadgeRunner] Viewer do canal ${channelId} desconectou. Reconectando...`);
  if (viewerEntry.gateway) {
    try { viewerEntry.gateway.destroy(false); } catch { /* ignorar */ }
  }

  for (let r = 0; r < VIEWER_RECONNECT_ATTEMPTS; r++) {
    if (viewerEntry.userIds.size === 0 || activeViewers.get(channelId) !== viewerEntry) {
      viewerEntry.reconnecting = false;
      if (viewerEntry.userIds.size === 0 && activeViewers.get(channelId) === viewerEntry) activeViewers.delete(channelId);
      return;
    }

    await sleep(backoffMs(r));

    let newViewer = null;
    try {
      newViewer = createViewerGateway(viewerEntry);
      await newViewer.connect();
      viewerEntry.gateway = newViewer;
      viewerEntry.viewerUserId = newViewer.userId;
      viewerEntry.reconnecting = false;
      console.log(`[streamBadgeRunner] Viewer reconectado no canal ${channelId} (Viewer ID: ${newViewer.userId})!`);
      return;
    } catch (err) {
      if (newViewer) {
        const fatal = newViewer.fatal;
        try { newViewer.destroy(false); } catch { /* ignorar */ }
        if (fatal) break;
      }
    }
  }

  viewerEntry.reconnecting = false;
  if (activeViewers.get(channelId) === viewerEntry) activeViewers.delete(channelId);

  const sessionStore = require('./state/sessionStore');
  for (const [userId, session] of Array.from(activeSessions.entries())) {
    if (session.channelId !== channelId || session.cancelled) continue;
    session.viewerHeld = false;
    if (session.isRotating) continue;

    session.cancelled = true;
    session.stoppedByDisconnect = true;
    if (session.disconnectTimer) {
      clearTimeout(session.disconnectTimer);
      session.disconnectTimer = null;
    }
    session.abortAll();
    activeSessions.delete(userId);
    sessionStore.setActiveStream(userId, null);

    const elapsed = session.countedMs;
    const pauseText =
      `## ${WARNING} Stream Badge — Progresso Pausado\n\n` +
      `> O espectador (viewer) foi desconectado e não pôde ser reconectado.\n` +
      `> **Tempo contado nesta sessão:** ${formatHours(elapsed)}\n\n` +
      `> Verifique a conta viewer configurada e clique em **Usar sistema** novamente.`;
    if (session.dmMessage) session.dmMessage.edit({ content: pauseText }).catch(() => {});
    else if (session.discordUser) session.discordUser.send({ content: pauseText }).catch(() => {});
  }
}

const viewerHealthTimer = setInterval(() => {
  for (const [channelId, entry] of Array.from(activeViewers.entries())) {
    if (entry.reconnecting || entry.pending) continue;
    const gw = entry.gateway;
    if (!gw || gw.destroyed || gw.fatal) {
      handleViewerDisconnected(channelId);
    }
  }
}, 30000);
if (viewerHealthTimer.unref) viewerHealthTimer.unref();

// ── Gerenciador de Gateway + Streamer por sessão de usuário ───────────────────

// ── Função Principal: runStreamBadge ────────────────────────────────────────────

async function runStreamBadge(userToken, userId, client, guildId, channelId, viewerToken, options = {}) {
  const initialCountedMs = Math.max(0, Number(options?.initialCountedMs) || 0);
  if (activeSessions.has(userId)) {
    const prev = activeSessions.get(userId);
    prev.cancelled = true;
    if (prev.disconnectTimer) {
      clearTimeout(prev.disconnectTimer);
      prev.disconnectTimer = null;
    }
    prev.abortAll();
    if (prev.channelId === channelId) prev.viewerHeld = false;
    else releaseSessionViewer(prev);
  }

  const session = {
    cancelled: false,
    stoppedByDisconnect: false,
    stoppedByUser: false,
    sbClient: null,
    sbGateway: null,
    streamer: null,
    cycleCtl: null,
    viewerGateway: null,
    viewerHeld: false,
    guildId,
    channelId,
    userId,
    discordUser: null,
    dmMessage: null,
    isRotating: false,
    isReconnecting: false,
    isConnectingVoice: false,
    disconnectTimer: null,
    countedMs: initialCountedMs,
    abortAll() {
      if (this.disconnectTimer) {
        clearTimeout(this.disconnectTimer);
        this.disconnectTimer = null;
      }
      try { if (this.cycleCtl) this.cycleCtl.abort(); } catch { /* ignorar */ }
      try { if (this.streamer) this.streamer.stopStream(); } catch { /* ignorar */ }
      try { if (this.streamer) this.streamer.leaveVoice(); } catch { /* ignorar */ }
      try { if (this.sbClient) this.sbClient.destroy(); } catch { /* ignorar */ }
    },
  };
  activeSessions.set(userId, session);

  const sessionStore = require('./state/sessionStore');

  try {
    const discordUser = await client.users.fetch(userId);
    session.discordUser = discordUser;

    // 1. Preparar telemetria, super properties, consentimento e validar canal
    const heartbeatSessionId = crypto.randomUUID();
    const launchSignature = crypto.randomUUID();
    const launchTs = Date.now();
    const { encoded: superProps, userAgent } = await buildSuperProperties(launchSignature, heartbeatSessionId);

    const analyticsToken = await getAnalyticsToken(userToken, superProps, userAgent).catch((err) => {
      if (err.message === 'UNAUTHORIZED') throw err;
      return null;
    });
    const baseCookie = await fetchBaseCookie(userAgent);
    const cookie = mergeCookies(baseCookie, sessionStore.getCookie ? sessionStore.getCookie(userId) : '');
    const consent = await ensureTelemetryConsent(userToken, superProps, userAgent, cookie);
    const science = new StreamScienceClient(
      userToken, superProps, analyticsToken, cookie, userAgent, launchSignature, heartbeatSessionId, launchTs,
    );

    const meRes = await httpRequest('GET', 'https://discord.com/api/v9/users/@me', makeHttpHeaders(userToken, superProps, userAgent)).catch(() => null);
    if (meRes?.status === 401) throw new Error('UNAUTHORIZED');
    const userPremiumTier = Number(meRes?.data?.premium_type) || 0;

    let guildName = guildId;
    let channelName = channelId;
    let realGuildId = guildId;
    let initialGuildTier = 0;
    let initialChannelBitrate = 64000;
    try {
      const chRes = await httpRequest('GET', `https://discord.com/api/v9/channels/${channelId}`, makeHttpHeaders(userToken, superProps, userAgent));
      if (chRes.status === 404 || chRes.status === 403) {
        sessionStore.setActiveStream(userId, null);
        await sendDm(discordUser, `## ${CROSS} Stream Badge — Erro\n\n> Canal de voz não encontrado ou sem permissão.`);
        return;
      }
      if (chRes.status === 200 && chRes.data?.name) {
        channelName = chRes.data.name;
        if (chRes.data.guild_id) realGuildId = chRes.data.guild_id;
        if (chRes.data.bitrate) initialChannelBitrate = Number(chRes.data.bitrate) || 64000;
      }
      const gRes = await httpRequest('GET', `https://discord.com/api/v9/guilds/${realGuildId}`, makeHttpHeaders(userToken, superProps, userAgent));
      if (gRes.status === 200 && gRes.data?.name) {
        guildName = gRes.data.name;
        if (gRes.data.premium_tier !== undefined) initialGuildTier = Number(gRes.data.premium_tier) || 0;
      }
    } catch { /* fallback com IDs */ }

    session.guildId = realGuildId;

    if (session.cancelled) return;
    let dmMessage = await sendDm(
      discordUser,
      `## ${LOADING} Stream Badge — Conectando...\n\n> **Servidor:** ${guildName}\n> **Canal:** ${channelName}\n` +
      (consent.warning ? `\n> ${WARNING} ${consent.warning}\n` : '') +
      `\n> Inicializando cliente Go Live com vídeo H.264, DAVE E2EE e telemetria Discord...`,
    );
    session.dmMessage = dmMessage;

    // 2. Carregar @dank074/discord-video-stream e aplicar hooks de mídia/op4
    const dvs = await loadVideoStreamLib();
    ensureMediaHooks(dvs.BaseMediaConnection);

    // 3. Conectar Viewer real (com VoiceLink v8 + UDP + DAVE)
    const acquireViewer = async () => {
      if (!viewerToken) return null;
      const gw = await ensureViewer(viewerToken, realGuildId, channelId, userId);
      session.viewerGateway = gw;
      session.viewerHeld = true;
      return gw;
    };

    for (let i = 0; i < 3 && viewerToken && !session.viewerHeld && !session.cancelled; i++) {
      try { await acquireViewer(); } catch (err) {
        console.warn(`[streamBadgeRunner] Viewer falhou (tentativa ${i + 1}/3):`, err.message);
        await sleep(2000 * (i + 1));
      }
    }

    if (session.cancelled) return;

    // 4. Conectar StreamerGateway leve + dvs.Streamer para o usuário
    const state = {
      msid: {},
      pixels: {},
      voiceHost: '',
      streamHost: '',
      streamKey: '',
      streamRegion: '',
      viewerIds: new Set(),
      live: false,
      liveSince: 0,
      lastUnpause: 0,
      playing: false,
      sciActive: false,
      sciOk: false,
      sciSince: 0,
      presentSince: 0,
      maxViewers: 0,
      zeroRecvSec: 0,
      ctx: null,
      inVoice: false,
      voiceLostSince: 0,
      daveTimer: null,
      cycleCountedMs: 0,
    };

    const connectGateway = async (attemptLimit = 5) => {
      for (let attempt = 0; attempt < attemptLimit && !session.cancelled; attempt++) {
        if (attempt > 0) await sleep(backoffMs(attempt));
        if (session.cancelled) return null;

        const gw = new StreamerGateway(
          userToken,
          realGuildId,
          channelId,
          `StreamerGateway:${userId}`,
          { guildTier: initialGuildTier, channelBitrate: initialChannelBitrate },
        );
        const sb = gw.clientAdapter;
        session.sbGateway = gw;
        session.sbClient = sb;

        sb.on('raw', (p) => {
          if (!p || !p.t) return;
          const d = p.d || {};
          if (p.t === 'VOICE_STATE_UPDATE' && d.user_id === userId && (!d.guild_id || d.guild_id === realGuildId)) {
            const nowInVoice = d.channel_id === channelId;
            state.inVoice = nowInVoice;
            if (nowInVoice) {
              session.lastVoiceJoinedAt = Date.now();
              if (session.disconnectTimer) {
                clearTimeout(session.disconnectTimer);
                session.disconnectTimer = null;
              }
            }
          } else if (p.t === 'VOICE_SERVER_UPDATE' && (!d.guild_id || d.guild_id === realGuildId)) {
            state.voiceHost = hostOf(d.endpoint);
          } else if (p.t === 'STREAM_SERVER_UPDATE' && String(d.stream_key || '').endsWith(':' + userId)) {
            state.streamHost = hostOf(d.endpoint);
          } else if ((p.t === 'STREAM_CREATE' || p.t === 'STREAM_UPDATE') && String(d.stream_key || '').endsWith(':' + userId)) {
            state.streamKey = d.stream_key;
            if (d.region) state.streamRegion = String(d.region);
            state.viewerIds = new Set((d.viewer_ids || []).map(String));
            if ((p.t === 'STREAM_CREATE' || d.paused === true) && Date.now() - state.lastUnpause > 2000) {
              state.lastUnpause = Date.now();
              try { sb.ws.broadcast({ op: 22, d: { stream_key: d.stream_key, paused: false } }); } catch { /* ignorar */ }
            }
          } else if (p.t === 'STREAM_DELETE' && String(d.stream_key || '').endsWith(':' + userId)) {
            state.streamKey = '';
            if (session.cycleCtl && !session.isRotating && !session.cancelled) {
              session.cycleCtl.abort();
            }
          }
        });

        sb.on('shardDisconnect', (ev) => {
          if (ev?.code === 4004) {
            session.fatalInvalidToken = true;
            session.cancelled = true;
            if (session.cycleCtl) session.cycleCtl.abort();
          }
        });

        try {
          await gw.connect();
          try {
            sb.ws.broadcast({
              op: 41,
              d: { initialization_timestamp: Date.now(), session_id: heartbeatSessionId, client_launch_id: launchSignature },
            });
          } catch { /* ignorar */ }

          const streamer = new dvs.Streamer(sb);
          streamer._badgeState = state;
          session.streamer = streamer;
          return { sb, streamer };
        } catch (err) {
          console.warn(`[streamBadgeRunner] Login gateway tentativa ${attempt + 1} falhou:`, err.message);
          try { sb.destroy(); } catch { /* ignorar */ }
          if (/invalid|unauthor|401|4004/i.test(String(err?.message || '')) || gw.fatalCode === 4004) {
            throw new Error('UNAUTHORIZED');
          }
        }
      }
      return null;
    };

    const connRes = await connectGateway(5);
    if (!connRes || session.cancelled) {
      if (!session.cancelled) {
        await sendDm(discordUser, `## ${CROSS} Stream Badge — Erro\n\n> Não foi possível conectar a conta ao Gateway do Discord.`);
      }
      return;
    }

    let badges = await fetchUserBadges(userToken, superProps, userAgent);
    let badgeLine = summarizeBadge(badges, /streaming/i, 19);

    const startingText =
      `## ${TICK} Stream Badge — Iniciando Go Live!\n\n` +
      `> **Servidor:** ${guildName}\n> **Canal:** ${channelName}\n` +
      (badgeLine ? `> ${badgeLine}\n` : '') +
      `\n> Conectando ao canal de voz e iniciando transmissão H.264 + DAVE E2EE...`;

    if (dmMessage) {
      await dmMessage.edit({ content: startingText }).catch(() => {});
    } else {
      dmMessage = await sendDm(discordUser, startingText);
      session.dmMessage = dmMessage;
    }

    const countChannelViewers = () => {
      const ids = new Set(state.viewerIds);
      try {
        const g = session.sbClient?.guilds?.cache?.get(realGuildId);
        const ch = g?.channels?.cache?.get(channelId);
        if (ch?.members) {
          for (const m of ch.members.values()) ids.add(m.id);
        }
      } catch { /* ignorar */ }
      if (session.viewerHeld && activeViewers.get(channelId)?.gateway?.inVoice) {
        const vid = activeViewers.get(channelId)?.viewerUserId;
        if (vid) ids.add(vid);
      }
      ids.delete(userId);
      return ids.size;
    };

    const startScience = async () => {
      if (state.sciActive || !state.live) return;
      state.sciActive = true;
      state.sciSince = Date.now();
      const g = session.sbClient?.guilds?.cache?.get(realGuildId);
      const ch = g?.channels?.cache?.get(channelId);
      const ctx = {
        guildId: realGuildId,
        channelId,
        userId,
        voiceMsid: state.msid.voice || '',
        streamMsid: state.msid.stream || '',
        voiceHost: state.voiceHost,
        streamHost: state.streamHost,
        fps: STREAM_CFG.fps,
        height: STREAM_CFG.height,
        width: STREAM_CFG.width,
        bitrate: ch?.bitrate || initialChannelBitrate,
        voiceStates: Math.max(1, ch?.members ? ch.members.size : 2),
        streamRegion: state.streamRegion,
        withAudio: ffmpegSupportsAudio,
        bitrateTarget: STREAM_CFG.bitrateKbps * 1000,
        bitrateMax: STREAM_CFG.maxBitrateKbps * 1000,
        guildTier: GUILD_TIER[String(g?.premiumTier)] || Number(g?.premiumTier) || initialGuildTier,
        userPremiumTier,
      };
      if (state.streamHost) {
        try { ctx.sfuAddress = (await dns.lookup(state.streamHost)).address; } catch { /* ignorar */ }
      }
      state.ctx = ctx;
      const res = await science.post(buildStartedEvents(ctx));
      if (state.ctx === ctx) state.sciOk = res.ok;
      console.log(`[streamBadgeRunner] Science started -> status ${res.info}`);

      if (state.daveTimer) clearTimeout(state.daveTimer);
      state.daveTimer = setTimeout(async () => {
        state.daveTimer = null;
        if (session.cancelled || !state.sciActive || state.ctx !== ctx) return;
        const roster = Math.max(2, countChannelViewers() + 1);
        await science.post([buildDaveEvent(ctx, roster, Date.now() - state.sciSince)]).catch(() => {});
      }, rnd(8500, 10500));
      if (state.daveTimer.unref) state.daveTimer.unref();
    };

    const endScienceCycle = async () => {
      if (state.daveTimer) {
        clearTimeout(state.daveTimer);
        state.daveTimer = null;
      }
      const ctx = state.ctx;
      const wasActive = state.sciActive;
      const since = state.sciSince;
      state.ctx = null;
      state.sciActive = false;
      state.sciOk = false;
      state.presentSince = 0;
      if (!wasActive || !ctx) return;
      ctx.maxViewers = state.maxViewers;
      ctx.zeroRecvSec = Math.round(state.zeroRecvSec);
      const durationSec = Math.max(1, (Date.now() - since) / 1000);
      const res = await science.post([buildEndedEvent(ctx, durationSec)]).catch(() => ({ info: 'err' }));
      console.log(`[streamBadgeRunner] Science ended (${Math.round(durationSec)}s) -> ${res.info}`);
    };

    // 5. Loop principal de ciclos Go Live (rotação a cada 4h igual Streamer.js)
    let lastDmUpdate = Date.now();
    let lastBadgePoll = Date.now();
    let lastViewerRetry = 0;

    while (!session.cancelled) {
      if (session.fatalInvalidToken) throw new Error('UNAUTHORIZED');

      // Aguarda eventual RESUME em andamento antes de destruir o gateway
      if (session.sbGateway?.alive && !session.sbClient?.isReady?.()) {
        const waitUntil = Date.now() + 12000;
        while (session.sbGateway?.alive && !session.sbClient?.isReady?.() && Date.now() < waitUntil && !session.cancelled) {
          await sleep(500);
        }
      }

      // Reconectar gateway se caiu de vez
      if (!session.sbClient?.isReady?.() || session.fatalInvalidToken) {
        if (session.fatalInvalidToken) throw new Error('UNAUTHORIZED');
        session.isReconnecting = true;
        try { session.sbClient?.destroy(); } catch { /* ignorar */ }
        const re = await connectGateway(STREAMER_RECONNECT_ATTEMPTS);
        session.isReconnecting = false;
        if (!re || session.cancelled) break;
      }

      // Garantir presença na call (com timeout e proteção contra reconexão)
      if (!state.inVoice || !session.streamer.voiceConnection || session.streamer.voiceConnection._closed) {
        try {
          await safeJoinVoice(session.streamer, realGuildId, channelId, session);
          state.inVoice = true;
          state.voiceLostSince = 0;
          sessionStore.setActiveStream(userId, {
            guildId: realGuildId,
            channelId,
            countedMs: session.countedMs,
            startedAt: launchTs,
          });
          await sleep(2500);
        } catch (err) {
          console.warn(`[streamBadgeRunner] Falha ao entrar em voz:`, err.message);
          await sleep(5000);
          continue;
        }
      }

      if (session.cancelled) break;

      const ctl = new AbortController();
      session.cycleCtl = ctl;
      const cyc = { ctl, reason: '', frame: 0, frameAt: Date.now() };
      state.msid.stream = '';
      state.streamKey = '';
      state.viewerIds.clear();
      state.maxViewers = 0;
      state.zeroRecvSec = 0;
      state.cycleCountedMs = 0;
      state.voiceLostSince = 0;
      state.live = false;

      const useAudio = ffmpegSupportsAudio;

      // Fonte de vídeo: se existe arquivo em ./video.mp4 (ou path em VIDEO_FILE env), usa esse
      // em loop infinito. Caso contrário, lavfi testsrc2 (barras coloridas).
      const path = require('path');
      const fs = require('fs');
      const videoFileEnv = process.env.VIDEO_FILE && process.env.VIDEO_FILE.trim();
      const videoFileCandidates = [
        videoFileEnv,
        path.join(__dirname, 'video.mp4'),
        path.join(__dirname, 'video.mkv'),
        path.join(__dirname, 'video.webm'),
      ].filter(Boolean);
      const videoFile = videoFileCandidates.find((p) => { try { return fs.statSync(p).isFile(); } catch { return false; } });

      let streamInput;
      let customInputOptions;
      let includeAudio;
      if (videoFile) {
        // Arquivo real — loop infinito, -re pra respeitar o framerate
        streamInput = videoFile;
        customInputOptions = ['-re', '-stream_loop', '-1'];
        includeAudio = useAudio; // usa áudio do arquivo se presente
        console.log(`[streamBadgeRunner] usando video file: ${videoFile}`);
      } else {
        streamInput = useAudio
          ? `testsrc2=size=${STREAM_CFG.width}x${STREAM_CFG.height}:rate=${STREAM_CFG.fps}[out0];sine=frequency=440:sample_rate=48000[out1]`
          : `testsrc2=size=${STREAM_CFG.width}x${STREAM_CFG.height}:rate=${STREAM_CFG.fps}`;
        customInputOptions = ['-re', '-f', 'lavfi'];
        includeAudio = useAudio;
      }

      const { command: prepCmd, output, promise: prepPromise } = safePrepareStream(dvs, streamInput, {
        width: STREAM_CFG.width,
        height: STREAM_CFG.height,
        frameRate: STREAM_CFG.fps,
        bitrateVideo: STREAM_CFG.bitrateKbps,
        bitrateVideoMax: STREAM_CFG.maxBitrateKbps,
        videoCodec: dvs.Utils && dvs.Utils.normalizeVideoCodec ? dvs.Utils.normalizeVideoCodec('H264') : 'H264',
        ...(dvs.Encoders && dvs.Encoders.software
          ? { encoder: dvs.Encoders.software({ x264: { preset: 'ultrafast' } }) }
          : {}),
        includeAudio,
        customInputOptions,
        customFfmpegFlags: includeAudio ? ['-tag:a', 'Opus'] : [],
      }, ctl.signal);

      ctl.signal.addEventListener('abort', () => {
        try { if (output && !output.destroyed) output.destroy(); } catch { /* ignorar */ }
      }, { once: true });

      const stderrTail = [];
      if (prepCmd?.on) {
        prepCmd.on('stderr', (line) => {
          const text = String(line || '').trim();
          if (text) {
            stderrTail.push(text);
            if (stderrTail.length > 8) stderrTail.shift();
          }
        });
        prepCmd.on('progress', (p) => {
          const f = Number(p?.frames) || 0;
          if (f >= cyc.frame) {
            cyc.frame = f;
            cyc.frameAt = Date.now();
          }
        });
        prepCmd.on('end', () => {
          if (!ctl.signal.aborted && !cyc.reason) {
            cyc.reason = 'ffmpeg-end';
            ctl.abort();
          }
        });
        prepCmd.on('error', (err) => {
          if (!ctl.signal.aborted) {
            const detail = stderrTail.slice(-3).join(' | ') || err?.shortMessage || err?.message || 'erro desconhecido';
            console.warn(`[streamBadgeRunner] FFmpeg encerrou com erro: ${detail}`);
            if (!cyc.reason) {
              cyc.reason = 'ffmpeg-error';
              ctl.abort();
            }
          }
        });
      }
      if (prepPromise?.catch) prepPromise.catch(() => {});

      const cycleStartAt = Date.now();
      let watchScheduled = false;
      state.playing = true;

      const playPromise = dvs.playStream(output, session.streamer, { type: 'go-live' }, ctl.signal);
      playPromise.catch((err) => {
        if (!ctl.signal.aborted && !cyc.reason) {
          console.warn('[streamBadgeRunner] playStream falhou:', err?.message || err);
          cyc.reason = 'play-error';
          ctl.abort();
        }
      });

      // Monitor do ciclo (ticks a cada 2s)
      let lastTickAt = Date.now();
      const rotateDeadline = Date.now() + STREAM_CFG.rotateIntervalMs;

      while (!session.cancelled && !ctl.signal.aborted) {
        await sleep(2000);
        const now = Date.now();
        const dt = now - lastTickAt;
        lastTickAt = now;

        if (session.cancelled || ctl.signal.aborted) break;

        // Readquirir viewer se faltou
        if (viewerToken && !session.viewerHeld && now - lastViewerRetry >= 30000) {
          lastViewerRetry = now;
          try { await acquireViewer(); } catch { /* tentar depois */ }
        }

        // Verificar se stream ficou live
        const sc = session.streamer?.voiceConnection?.streamConnection;
        if (!state.live && sc && !sc._closed && (state.msid.stream || (state.streamKey && now - cycleStartAt > 10000))) {
          state.live = true;
          state.liveSince = now;
          runPreviewLoop(
            userToken,
            superProps,
            userAgent,
            state.streamKey || `guild:${realGuildId}:${channelId}:${userId}`,
            () => state.live && !ctl.signal.aborted && !session.cancelled,
          ).catch(() => {});
        }

        // Watcher assiste 5s após Go Live iniciar (stream_watcher.py STREAM_JOIN_DELAY)
        if (state.live && !watchScheduled && now - state.liveSince >= STREAM_CFG.viewerJoinDelayMs) {
          watchScheduled = true;
          watchViaViewer(channelId, userId);
        }

        const vCount = countChannelViewers();
        if (vCount > state.maxViewers) state.maxViewers = vCount;
        if (state.sciActive && state.viewerIds.size === 0) state.zeroRecvSec += dt / 1000;

        // Dispara /api/v9/science 3s após haver viewer presente
        if (state.live && !state.sciActive) {
          if (vCount > 0) {
            if (!state.presentSince) state.presentSince = now;
            if (now - state.presentSince >= STREAM_CFG.viewerGraceMs) {
              startScience().catch((err) => console.warn('[streamBadgeRunner] Science start erro:', err.message));
            }
          } else {
            state.presentSince = 0;
          }
        }

        // Contabilizar tempo real apenas quando live + viewer + frames rodando + science OK
        const framesOk = now - cyc.frameAt < 10000;
        if (state.live && vCount > 0 && framesOk && state.sciOk && dt > 0 && dt < 10000) {
          session.countedMs += dt;
          state.cycleCountedMs += dt;
        }

        // Atualizar badge progress via API a cada 30 min
        if (now - lastBadgePoll >= 30 * 60 * 1000) {
          lastBadgePoll = now;
          badges = await fetchUserBadges(userToken, superProps, userAgent);
          const fresh = summarizeBadge(badges, /streaming/i, 19);
          if (fresh) badgeLine = fresh;
        }

        // Atualizar DM e checkpoint a cada 5 min
        if (now - lastDmUpdate >= STREAM_CFG.dmUpdateIntervalMs) {
          lastDmUpdate = now;
          if (!session.cancelled) {
            sessionStore.setActiveStream(userId, {
              guildId: realGuildId,
              channelId,
              countedMs: session.countedMs,
              startedAt: launchTs,
            });
          }
          if (dmMessage) {
            await dmMessage
              .edit({ content: buildProgressText(session.countedMs, guildName, channelName, vCount, state.sciOk, badgeLine) })
              .catch(() => {});
          }
        }

        // Rotação limpa a cada 4h
        if (now >= rotateDeadline) {
          cyc.reason = 'rotate';
          session.isRotating = true;
          ctl.abort();
          break;
        }

        // Detecta congelamento do ffmpeg, falha ao iniciar Go Live ou perda do Stream/VoiceConnection
        const vc = session.streamer?.voiceConnection;
        if ((!vc || vc._closed) && now - cycleStartAt > 10000) {
          state.inVoice = false;
          cyc.reason = 'voice-lost';
          ctl.abort();
          break;
        }
        if (!state.inVoice && now - cycleStartAt > 10000) {
          if (!state.voiceLostSince) state.voiceLostSince = now;
          if (now - state.voiceLostSince >= VOICE_LOST_GRACE_MS) {
            cyc.reason = 'voice-state-lost';
            ctl.abort();
            break;
          }
        } else {
          state.voiceLostSince = 0;
        }
        if (!state.live && now - cycleStartAt > 35000) {
          cyc.reason = 'first-frame-timeout';
          ctl.abort();
          break;
        }
        if (state.live && (!sc || sc._closed)) {
          cyc.reason = 'stream-lost';
          ctl.abort();
          break;
        }
        if (now - cyc.frameAt > 20000) {
          cyc.reason = 'frozen';
          ctl.abort();
          break;
        }
      }

      // Finalizar ciclo e enviar video_stream_ended pro /science
      state.playing = false;
      state.live = false;
      ctl.abort();
      await endScienceCycle();
      try { session.streamer.stopStream(); } catch { /* ignorar */ }
      session.cycleCtl = null;
      session.isRotating = false;

      if (!session.cancelled) {
        await sleep(3000);
      }
    }

    // Cleanup final
    const shouldLeave = session.stoppedByUser === true;
    try { if (session.streamer) session.streamer.stopStream(); } catch { /* ignorar */ }
    if (shouldLeave) {
      try { if (session.streamer) session.streamer.leaveVoice(); } catch { /* ignorar */ }
    }
    try { if (session.sbClient) session.sbClient.destroy(); } catch { /* ignorar */ }
    releaseSessionViewer(session);

    if (!session.stoppedByDisconnect && !session.stoppedByUser) {
      sessionStore.setActiveStream(userId, null);
      const finalText =
        `## ${CROSS} Stream Badge — Encerrada\n\n` +
        `> Transmissão encerrada.\n` +
        `> **Tempo total contado:** ${formatHours(session.countedMs)}`;
      if (dmMessage) await dmMessage.edit({ content: finalText }).catch(() => {});
    }
  } catch (err) {
    console.error(`[streamBadgeRunner] Erro fatal para userId=${userId}:`, err);
    if (err.message === 'UNAUTHORIZED') {
      const authGuard = require('./services/authGuard');
      authGuard.handleUnauthorized(userId);
      sessionStore.setActiveStream(userId, null);
      const user = session.discordUser || (await client.users.fetch(userId).catch(() => null));
      if (user) {
        await sendDm(
          user,
          `## ${CROSS} Stream Badge — Sessão Expirada\n\n> Seu token expirou ou foi rejeitado pelo Discord. Faça **Login** novamente no painel.`,
        );
      }
    } else {
      const user = session.discordUser || (await client.users.fetch(userId).catch(() => null));
      if (user) await sendDm(user, `## ${CROSS} Stream Badge — Erro\n\n> ${err.message}`);
    }
  } finally {
    if (activeSessions.get(userId) === session) {
      session.abortAll();
      releaseSessionViewer(session);
      removeSession(session);
    }
  }
}

// ── Cancelamento Manual e Eventos de Voz ────────────────────────────────────────

async function cancelStreamBadge(userId) {
  const session = activeSessions.get(userId);
  if (!session) return false;

  console.log(`[streamBadgeRunner] Parando manualmente sessão de ${userId}...`);
  session.cancelled = true;
  session.stoppedByUser = true;
  session.abortAll();
  releaseSessionViewer(session);
  removeSession(session);

  const sessionStore = require('./state/sessionStore');
  sessionStore.setActiveStream(userId, null);

  const stopText =
    `## <:dontme:1571174900872388698> Stream Badge — Encerrada\n\n` +
    `> Sua transmissão foi parada manualmente pelo painel.\n` +
    `> Sua conta foi desconectada do canal de voz.\n` +
    `> **Tempo contado:** ${formatHours(session.countedMs)}`;

  if (session.dmMessage) await session.dmMessage.edit({ content: stopText }).catch(() => {});
  else if (session.discordUser) await session.discordUser.send({ content: stopText }).catch(() => {});
  return true;
}

function handleMemberJoinedVoice(channelId, memberId) {
  const session = activeSessions.get(memberId);
  if (session && session.channelId === channelId) {
    session.lastVoiceJoinedAt = Date.now();
    if (session.disconnectTimer) {
      clearTimeout(session.disconnectTimer);
      session.disconnectTimer = null;
    }
  }
}

async function handleMemberLeftVoice(channelId, memberId, client = null, newChannelId = null) {
  const viewerEntry = activeViewers.get(channelId);
  const isViewer = viewerEntry && (viewerEntry.viewerUserId === memberId || viewerEntry.gateway?.userId === memberId);

  if (isViewer) {
    handleViewerDisconnected(channelId);
    return;
  }

  for (const [userId, session] of Array.from(activeSessions.entries())) {
    if (session.channelId !== channelId) continue;
    const isThisStreamer = session.userId === memberId || session.sbClient?.user?.id === memberId;
    if (!isThisStreamer || session.isRotating || session.isReconnecting || session.isConnectingVoice || session.cancelled) continue;

    if (session.disconnectTimer) clearTimeout(session.disconnectTimer);
    const movedToAnotherChannel = Boolean(newChannelId && newChannelId !== channelId);
    const graceMs = movedToAnotherChannel ? VOICE_MOVE_GRACE_MS : VOICE_LEAVE_GRACE_MS;
    const leftAt = Date.now();

    session.disconnectTimer = setTimeout(() => {
      session.disconnectTimer = null;
      if (
        session.cancelled ||
        session.stoppedByUser ||
        session.isRotating ||
        session.isReconnecting ||
        session.isConnectingVoice ||
        activeSessions.get(userId) !== session
      ) {
        return;
      }

      // Confirma se não houve reconexão após a saída e se a conta continua fora da call
      if ((session.lastVoiceJoinedAt || 0) > leftAt) return;
      const guild = client?.guilds?.cache?.get(session.guildId);
      const cachedChannelId = guild?.voiceStates?.cache?.get(userId)?.channelId || null;
      if (cachedChannelId === channelId) return;

      console.log(`[streamBadgeRunner] Streamer ${userId} saiu da call ${channelId} (confirmado após ${graceMs}ms). Pausando sessão...`);
      session.cancelled = true;
      session.stoppedByDisconnect = true;
      session.abortAll();
      releaseSessionViewer(session);
      removeSession(session);

      const sessionStore = require('./state/sessionStore');
      sessionStore.setActiveStream(userId, null);

      const pauseText =
        `## ${WARNING} Stream Badge — Progresso Pausado\n\n` +
        `> Você saiu ou foi desconectado do canal de voz.\n` +
        `> **Tempo contado nesta sessão:** ${formatHours(session.countedMs)}\n\n` +
        `> Para retomar, clique em **Usar sistema** novamente no painel.`;

      if (session.dmMessage) session.dmMessage.edit({ content: pauseText }).catch(() => {});
      else if (session.discordUser) session.discordUser.send({ content: pauseText }).catch(() => {});
    }, graceMs);
    if (session.disconnectTimer.unref) session.disconnectTimer.unref();
  }
}

let streamRecoveryStarted = false;
function startStreamRecovery(client) {
  if (streamRecoveryStarted) return;
  streamRecoveryStarted = true;
  const sessionStore = require('./state/sessionStore');
  const entries = sessionStore.getAllActiveStreams ? sessionStore.getAllActiveStreams() : [];
  if (!entries.length) return;

  const timer = setTimeout(async () => {
    let idx = 0;
    for (const entry of entries) {
      const { userId, token, activeStream } = entry;
      if (!token || !activeStream?.guildId || !activeStream?.channelId) continue;
      if (activeSessions.has(userId)) continue;
      const viewerToken = sessionStore.getStreamToken(activeStream.guildId);
      if (!viewerToken) continue;

      if (idx > 0) await sleep(2000);
      idx++;
      console.log(`[streamBadgeRunner] Retomando Stream Badge após restart para userId=${userId} no canal ${activeStream.channelId}`);
      runStreamBadge(token, userId, client, activeStream.guildId, activeStream.channelId, viewerToken, {
        initialCountedMs: Number(activeStream.countedMs) || 0,
        isRecovery: true,
      }).catch((err) => {
        console.warn(`[streamBadgeRunner] Falha ao retomar stream de ${userId}:`, err.message);
      });
    }
  }, 5000);
  if (timer.unref) timer.unref();
}

function isStreamActive(userId) {
  return activeSessions.has(userId);
}

async function sendDm(discordUser, content) {
  try {
    return await discordUser.send({ content });
  } catch {
    return null;
  }
}

module.exports = {
  runStreamBadge,
  cancelStreamBadge,
  isStreamActive,
  handleMemberLeftVoice,
  handleMemberJoinedVoice,
  startStreamRecovery,
  STREAM_TIERS,
};
