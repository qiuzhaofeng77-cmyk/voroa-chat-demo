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
    header = Buffer.alloc(