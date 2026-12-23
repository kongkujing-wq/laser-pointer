// 仮想レーザーポインターの中継サーバー(Node.js + ws のみ)
// 同じルームコードの「送信側」から「表示側」へ、座標とページ送りだけを転送する。
// メッセージの内容は保存もログ出力もしない。
'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 8080;
const MAX_ROOM_MEMBERS = 8; // 1ルームの上限

const rooms = new Map(); // ルームコード -> Set<接続>

// Render などのヘルスチェック用
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('ok');
});

const wss = new WebSocketServer({ server, maxPayload: 256 });

function send(ws, msg) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

// ルーム内の全員に、表示側と送信側の人数を知らせる
function notifyPeers(code) {
  const members = rooms.get(code);
  if (!members) return;
  let viewers = 0;
  let senders = 0;
  for (const m of members) {
    if (m.role === 'viewer') viewers++;
    else senders++;
  }
  for (const m of members) send(m, { type: 'peers', viewers, senders });
}

function leave(ws) {
  const code = ws.room;
  const members = rooms.get(code);
  if (!members) return;
  members.delete(ws);
  ws.room = null;
  if (members.size === 0) rooms.delete(code);
  else notifyPeers(code);
}

function join(ws, msg) {
  if (typeof msg.room !== 'string' || !/^[A-Z0-9]{4,6}$/i.test(msg.room)) {
    return send(ws, { type: 'error', message: 'bad room' });
  }
  const code = msg.room.toUpperCase();
  leave(ws);
  const members = rooms.get(code) || new Set();
  if (members.size >= MAX_ROOM_MEMBERS) {
    return send(ws, { type: 'error', message: 'room full' });
  }
  ws.room = code;
  ws.role = msg.role === 'viewer' ? 'viewer' : 'sender';
  members.add(ws);
  rooms.set(code, members);
  notifyPeers(code);
}

// 転送してよい形だけを作り直して返す(余分な項目は捨てる)
function sanitize(msg) {
  if (msg.type === 'next' || msg.type === 'prev') return { type: msg.type };
  if (msg.type === 'move' && Number.isFinite(msg.x) && Number.isFinite(msg.y)) {
    const clamp = (v) => Math.min(1, Math.max(0, v));
    return { type: 'move', x: clamp(msg.x), y: clamp(msg.y) };
  }
  return null;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('error', () => {}); // 大きすぎるメッセージなどは、切断されるだけにする
  ws.on('close', () => leave(ws));

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'ping') return send(ws, { type: 'pong' });
    if (msg.type === 'join') return join(ws, msg);
    if (!ws.room || ws.role !== 'sender') return;

    const out = sanitize(msg);
    if (!out) return;
    for (const m of rooms.get(ws.room)) {
      if (m.role === 'viewer') send(m, out);
    }
  });
});

// 応答のない接続を30秒ごとに片付ける
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);
wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => console.log(`relay listening on ${PORT}`));
