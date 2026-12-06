# Realtime Chat Demo

A minimal realtime chat page. Plain Node.js, zero dependencies.

- `GET /` serves the chat page
- `GET /healthz` returns `ok`
- `WS /ws` broadcasts every text message to all connected visitors

Run: `node server.js` (listens on `PORT`, default 8080).
