// Realtime chat demo: plain Node.js, zero dependencies.
// Serves a chat page over HTTP and broadcasts messages over WebSocket (/ws).
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const clients = new Set();

const PAGE = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>实时聊天演示</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 0; background: #eef2f7; color: #1c2733; }
  main { max-width: 640px; margin: 24px auto; background: #fff; border-radius: 12px; padding: 20px; box-shadow: 0 2px 12px rgba(0,0,0,.08); }
  h1 { font-size: 20px; margin: 0 0 4px; }
  #status { font-size: 13px; color: #5a6b7c; margin-bottom: 12px; }
  #log { height: 320px; overflow-y: auto; border: 1px solid #dde5ee; border-radius: 8px; padding: 10px; background: #f8fafc; }
  .msg { margin: 6px 0; word-break: break-word; }
  .sys { color: #8a99ab; font-size: 13px; }
  form { display: flex; gap: 8px; margin-top: 12px; }
  input { flex: 1; padding: 10px; border: 1px solid #ccd6e2; border-radius: 8px; font-size: 15px; }
  button { padding: 10px 18px; border: 0; border-radius: 8px; background: #2563eb; color: #fff; font-size: 15px; cursor: pointer; }
</style>
</head>
<body>
<main>
  <h1>实时聊天演示</h1>
  <div id="status">连接中…</div>
  <div id="log"></div>
  <form id="form">
    <input id="input" placeholder="输入消息，回车发送" autocomplete="off" maxlength="500">
    <button type="submit">发送</button>
  </form>
</main>
<script>
  const log = document.getElementById('log');
  const status = document.getElementById('status');
  const name = '访客' + Math.floor(Math.random() * 9000 + 1000);
  function add(text, cls) {
    const div = document.createElement('div');
    div.className = 'msg' + (cls ? ' ' + cls : '');
    div.textContent = text;
    log.appendChild(div);
    log.scrollTop = log.scrollHeight;
  }
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const ws = new WebSocket(proto + '//' + location.host + '/ws');
  ws.onopen = () => { status.textContent = '已连接（' + name + '），WebSocket 通道正常'; add('已加入聊天室', 'sys'); };
  ws.onmessage = (e) => add(e.data);
  ws.onclose = () => { status.textContent = '连接已断开，刷新页面重连'; };
  ws.onerror = () => { status.textContent = '连接出错'; };
  document.getElementById('form').addEventListener('submit', (e) => {
    e.preventDefault();
    const input = document.getElementById('input');
    const text = input.value.trim();
    if (!text || ws.readyState !== WebSocket.OPEN) return;
    ws.send(name + '：' + text);
    input.value = '';
  });
</script>
</body>
</html>`;

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(PAGE);
});

function sendFrame(socket, text) {
  const payload = Buffer.from(text, 'utf8');
  let header;
  if (payload.length < 126) {
    header = Buffer.from([0x81, payload.length]);
  } else if (payload.length < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  socket.write(Buffer.concat([header, payload]));
}

function broadcast(text) {
  for (const socket of clients) {
    try { sendFrame(socket, text); } catch (e) { /* dropped below */ }
  }
}

server.on('upgrade', (req, socket) => {
  if (req.url !== '/ws' || !req.headers['sec-websocket-key']) {
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash('sha1')
    .update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  clients.add(socket);
  broadcast('系统：有人加入，当前在线 ' + clients.size + ' 人');

  let buffer = Buffer.alloc(0);
  socket.on('data', (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 2) {
      const opcode = buffer[0] & 0x0f;
      const masked = (buffer[1] & 0x80) !== 0;
      let length = buffer[1] & 0x7f;
      let offset = 2;
      if (length === 126) {
        if (buffer.length < offset + 2) return;
        length = buffer.readUInt16BE(offset);
        offset += 2;
      } else if (length === 127) {
        if (buffer.length < offset + 8) return;
        length = Number(buffer.readBigUInt64BE(offset));
        offset += 8;
      }
      let mask = null;
      if (masked) {
        if (buffer.length < offset + 4) return;
        mask = buffer.subarray(offset, offset + 4);
        offset += 4;
      }
      if (buffer.length < offset + length) return;
      let payload = Buffer.from(buffer.subarray(offset, offset + length));
      buffer = buffer.subarray(offset + length);
      if (mask) {
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
      }
      if (opcode === 0x8) { socket.end(); return; }
      if (opcode === 0x9) { socket.write(Buffer.from([0x8a, 0])); continue; }
      if (opcode === 0x1) {
        const text = payload.toString('utf8').slice(0, 1000);
        if (text) broadcast(text);
      }
    }
  });
  const leave = () => {
    if (clients.delete(socket)) {
      broadcast('系统：有人离开，当前在线 ' + clients.size + ' 人');
    }
  };
  socket.on('close', leave);
  socket.on('error', leave);
});

server.listen(PORT, () => {
  console.log('chat demo listening on port ' + PORT);
});
