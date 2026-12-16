// Stub — chamado quando token é rejeitado pelo Discord (401/4004).
module.exports = {
  handleUnauthorized: (userId) => {
    console.warn(`[authGuard] token do userId=${userId} rejeitado — faça login novamente no bot.`);
  },
};
