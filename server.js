const http = require('http');
const net = require('net');
const crypto = require('crypto');

const UUID = 'd342d11e-d424-4583-b36e-524ab1f0afa4';
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');
const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<h1>Service Running</h1>');
});

function sendWs(socket, data, opcode = 0x82) {
  if (socket.destroyed || !socket.writable) return;
  const len = data.length;
  let header;
  if (len < 126) {
    header = Buffer.from([opcode, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  socket.write(Buffer.concat([header, data]));
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || !req.url.startsWith('/ws')) {
    socket.destroy();
    return;
  }

  // 关闭 Nagle 算法，降低小包延迟
  socket.setNoDelay(true);

  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  let buf = Buffer.alloc(0);
  let remote = null;
  let initialized = false;
  let remoteConnected = false;
  let pendingChunks = [];

  socket.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const opcode = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let payloadLen = buf[1] & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (buf.length < 4) return;
        payloadLen = buf.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (buf.length < 10) return;
        payloadLen = Number(buf.readBigUInt64BE(2));
        offset = 10;
      }

      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + payloadLen) return;

      let payload = buf.subarray(offset + maskLen, offset + maskLen + payloadLen);
      if (masked) {
        const mask = buf.subarray(offset, offset + 4);
        const unmasked = Buffer.allocUnsafe(payloadLen);
        for (let i = 0; i < payloadLen; i++) {
          unmasked[i] = payload[i] ^ mask[i & 3];
        }
        payload = unmasked;
      }
      buf = buf.subarray(offset + maskLen + payloadLen);

      // 关闭帧
      if (opcode === 0x8) {
        socket.end();
        if (remote) remote.end();
        return;
      }
      // Ping 帧：回复 Pong
      if (opcode === 0x9) {
        sendWs(socket, payload, 0x8a);
        continue;
      }
      // Pong 帧：直接忽略，避免误转发给目标服务器
      if (opcode === 0xa) {
        continue;
      }
      // 仅处理数据帧（continuation / text / binary）
      if (opcode !== 0x0 && opcode !== 0x1 && opcode !== 0x2) {
        continue;
      }

      if (!initialized) {
        initialized = true;
        if (payload.length < 24 || !payload.subarray(1, 17).equals(UUID_BYTES)) {
          socket.destroy();
          return;
        }
        const version = payload[0];
        const addonsLen = payload[17];
        let pos = 18 + addonsLen;
        if (pos >= payload.length) {
          socket.destroy();
          return;
        }
        const cmd = payload[pos++];
        if (cmd !== 1) {
          socket.destroy();
          return;
        }
        const port = payload.readUInt16BE(pos);
        pos += 2;
        const atyp = payload[pos++];
        let host = '';
        if (atyp === 1) {
          host = Array.from(payload.subarray(pos, pos + 4)).join('.');
          pos += 4;
        } else if (atyp === 2) {
          const len = payload[pos++];
          host = payload.subarray(pos, pos + len).toString('utf8');
          pos += len;
        } else if (atyp === 3) {
          const parts = [];
          for (let i = 0; i < 8; i++) {
            parts.push(payload.readUInt16BE(pos + i * 2).toString(16));
          }
          host = parts.join(':');
          pos += 16;
        } else {
          socket.destroy();
          return;
        }

        const firstData = payload.subarray(pos);
        if (firstData.length > 0) {
          pendingChunks.push(firstData);
        }

        remote = net.connect(port, host, () => {
          remote.setNoDelay(true);
          remoteConnected = true;
          sendWs(socket, Buffer.from([version, 0]));
          // 按到达顺序依次发送排队的数据，防止首包乱序
          for (const item of pendingChunks) {
            if (!remote.destroyed && remote.writable) {
              remote.write(item);
            }
          }
          pendingChunks = [];
        });

        remote.on('data', (d) => sendWs(socket, d));
        remote.on('error', () => {
          pendingChunks = [];
          socket.destroy();
        });
        remote.on('close', () => {
          pendingChunks = [];
          socket.end();
        });
      } else {
        if (remoteConnected && remote && !remote.destroyed) {
          remote.write(payload);
        } else if (!remoteConnected) {
          // 目标服务器尚未握手完成时先缓存，等连通后顺序发出
          pendingChunks.push(payload);
        }
      }
    }
  });

  socket.on('error', () => {
    pendingChunks = [];
    if (remote) remote.destroy();
  });
  socket.on('close', () => {
    pendingChunks = [];
    if (remote) remote.destroy();
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Listening on port ${PORT}`);
});