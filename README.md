# Stream Badge Sidecar (Railway)

Node sidecar que faz Go Live real (H.264 + DAVE E2EE) pros selfbots do bot Python.

## Deploy no Railway

1. Cria um repo GitHub novo (público ou privado). Sobe TODOS os arquivos desta pasta mantendo a estrutura (`state/sessionStore.js`, `services/authGuard.js` ficam em subpastas).
2. Vai em https://railway.com/ → **New Project** → **GitHub Repository** → seleciona o repo.
3. Railway detecta `nixpacks.toml` e instala node20 + ffmpeg. Build automático.
4. Em **Variables**, adiciona:
   - `API_KEY` = uma string secreta qualquer (ex: `openssl rand -hex 32`). O bot Python usa isso no header `X-API-Key`.
5. Em **Settings → Networking**, clica **Generate Domain**. Copia a URL pública, ex: `https://seu-app.up.railway.app`.

## Como o bot Python chama

```
POST https://seu-app.up.railway.app/start
Headers: X-API-Key: <API_KEY>
Body: {
  "userToken": "<token da conta streamer>",
  "userId":    "<id da conta streamer>",
  "viewerToken": "<token da conta viewer admin>",
  "guildId":   "1546623016463507506",
  "channelId": "1550691548100821073"
}

POST https://seu-app.up.railway.app/stop
Body: { "userId": "..." }

GET https://seu-app.up.railway.app/status/<userId>
```

## Limites importantes

- Railway Trial mata o serviço quando acaba crédito. Pra 24/7 precisa plano pago.
- Cada stream consome RAM + CPU (ffmpeg encoda H.264 em tempo real). Com 5+ streams simultâneas, upa tier do Railway.
- `@snazzah/davey` baixa binários nativos no `npm install`. Se falhar na build, Railway logs mostram o erro.
- Os módulos `badgeRunner.js`, `state/sessionStore.js`, `services/authGuard.js` aqui são STUBS mínimos. Funcionam mas não têm persistência entre deploys.
