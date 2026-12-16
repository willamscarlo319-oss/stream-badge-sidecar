// Stub em memória — streamBadgeRunner.js chama estas funções.
const _activeStreams = new Map();
const _streamTokens = new Map(); // guildId -> viewerToken

module.exports = {
  getCookie: (_userId) => '',
  setActiveStream: (userId, data) => {
    if (data === null) _activeStreams.delete(userId);
    else _activeStreams.set(userId, data);
  },
  getAllActiveStreams: () => Array.from(_activeStreams.entries()).map(([userId, activeStream]) => ({
    userId, token: process.env[`TOKEN_${userId}`] || process.env.USER_TOKEN, activeStream,
  })),
  getStreamToken: (guildId) => _streamTokens.get(String(guildId)) || process.env.VIEWER_TOKEN || '',
  setStreamToken: (guildId, token) => _streamTokens.set(String(guildId), token),
};
