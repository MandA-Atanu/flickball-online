/**
 * Flickball Online Multiplayer Server (1v1 WebSocket + automatic HTTP SSE fallback)
 *
 * Works across Wi-Fi, mobile data, NATs, firewalls, AND strict HTTP proxies
 * that block WebSocket upgrades (automatic fallback to SSE + POST).
 *
 * - Serves the Flickball client from /public/index.html
 * - 4-letter room codes (create / join / invite link ?room=XXXX)
 * - Quick Match queue (auto-pairs 2 players)
 * - Latest-state snapshot relay (prevents lag buildup & head-of-line stalling)
 * - Server-managed heartbeats & RTT ping/pong
 * - Graceful disconnect & rematch/lobby return support
 */

'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '3000', 10);
const PUBLIC_DIR = path.join(__dirname, 'public');
const CODE_CHARS = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const MAX_PAYLOAD = 256 * 1024; // 256 KB safety cap per message
const MAX_ROOMS = 500;
const HEARTBEAT_MS = 15000;

/** @type {Map<string, Room>} */
const rooms = new Map();
/** @type {Set<Client>} */
const allClients = new Set();
/** @type {Map<string, Client>} */
const sseClients = new Map();
/** @type {Array<Client>} */
const quickQueue = [];
/** @type {Array<{id:number,from:string,text:string,ts:number,roomCode?:string}>} */
const chatHistory = [];
const MAX_CHAT_HISTORY = 50;

let nextClientId = 1;
let nextChatId = 1;

function sendToClient(client, payload) {
  if (!client || client.closed) return false;
  const text = typeof payload === 'string' ? payload : JSON.stringify(payload);
  try {
    if (client.transport === 'ws') {
      if (!client.ws || client.ws.readyState !== WebSocket.OPEN) return false;
      client.ws.send(text);
      return true;
    }
    if (client.transport === 'sse') {
      if (!client.res || client.res.writableEnded || client.res.destroyed) return false;
      client.res.write(`data: ${text}\n\n`);
      return true;
    }
  } catch {
    return false;
  }
  return false;
}

function isClientOpen(client) {
  if (!client || client.closed) return false;
  if (client.transport === 'ws') return !!client.ws && client.ws.readyState === WebSocket.OPEN;
  if (client.transport === 'sse') return !!client.res && !client.res.writableEnded && !client.res.destroyed;
  return false;
}

function genCode() {
  for (let attempt = 0; attempt < 50; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return null;
}

function cleanName(raw, fallback) {
  if (typeof raw !== 'string') return fallback;
  const s = raw.replace(/[\r\n\t<>]/g, '').trim().slice(0, 18);
  return s || fallback;
}

function removeFromQueue(client) {
  const idx = quickQueue.indexOf(client);
  if (idx !== -1) quickQueue.splice(idx, 1);
}

function broadcastStats() {
  const openRooms = [];
  for (const r of rooms.values()) {
    if (r.isPublic && !r.guest) {
      openRooms.push({
        code: r.code,
        host: r.host.name,
        rating: r.host.rating,
        map: r.map,
      });
    }
  }
  const msg = JSON.stringify({
    t: 'stats',
    online: allClients.size,
    rooms: rooms.size,
    queue: quickQueue.length,
    openRooms: openRooms.slice(0, 12),
  });
  for (const c of allClients) {
    if (isClientOpen(c)) sendToClient(c, msg);
  }
}

function leaveRoom(client, notifyPeer = true) {
  removeFromQueue(client);
  const code = client.room;
  if (!code) return;
  const room = rooms.get(code);
  client.room = null;
  client.role = null;
  client.ready = false;
  if (!room) return;

  const peer = room.host === client ? room.guest : room.host;
  if (room.host === client) {
    rooms.delete(code);
    if (notifyPeer && peer) {
      peer.room = null;
      peer.role = null;
      peer.ready = false;
      sendToClient(peer, { t: 'peer_left', role: 'host', msg: 'Host left the room.' });
    }
  } else if (room.guest === client) {
    room.guest = null;
    room.inMatch = false;
    if (notifyPeer && room.host) {
      sendToClient(room.host, { t: 'peer_left', role: 'guest', msg: 'Opponent left the room.' });
    }
  }
  broadcastStats();
}

function destroyClient(client) {
  if (!client || client.closed) return;
  client.closed = true;
  allClients.delete(client);
  if (client.transport === 'sse') sseClients.delete(client.id);
  leaveRoom(client, true);
  broadcastStats();
}

function pairIntoRoom(host, guest, isQuick = false) {
  const code = genCode();
  if (!code) {
    sendToClient(host, { t: 'err', msg: 'Server is full. Try again shortly.' });
    sendToClient(guest, { t: 'err', msg: 'Server is full. Try again shortly.' });
    return;
  }
  const room = {
    code,
    host,
    guest,
    isPublic: false,
    createdAt: Date.now(),
    map: 0,
    inMatch: false,
  };
  rooms.set(code, room);

  host.room = code;
  host.role = 'host';
  host.ready = false;

  guest.room = code;
  guest.role = 'guest';
  guest.ready = false;

  sendToClient(host, { t: 'created', code, quick: isQuick });
  sendToClient(guest, {
    t: 'joined',
    code,
    quick: isQuick,
    opp: { name: host.name, ch: host.ch, rating: host.rating },
    map: room.map,
  });
  sendToClient(host, {
    t: 'guest_joined',
    code,
    opp: { name: guest.name, ch: guest.ch, rating: guest.rating },
  });
  broadcastStats();
}

/**
 * Flush latest queued state snapshot to the guest without piling up stale frames.
 */
function relaySnapshot(target, rawText) {
  if (!isClientOpen(target)) return;
  const buffered = target.transport === 'ws' && target.ws ? target.ws.bufferedAmount : 0;
  if (buffered > 32 * 1024) {
    target.pendingSnap = rawText;
    if (!target.snapScheduled) {
      target.snapScheduled = true;
      setTimeout(() => {
        target.snapScheduled = false;
        const latest = target.pendingSnap;
        target.pendingSnap = null;
        if (latest) sendToClient(target, latest);
      }, 20);
    }
    return;
  }
  target.pendingSnap = null;
  sendToClient(target, rawText);
}

function handleClientMessage(client, rawText) {
  let msg;
  try {
    msg = JSON.parse(rawText);
  } catch {
    return;
  }
  if (!msg || typeof msg.t !== 'string') return;

  // Fast path: high-frequency game state snapshot relay (host -> guest)
  if (msg.t === 's') {
    const room = client.room && rooms.get(client.room);
    if (!room || room.host !== client || !room.guest) return;
    relaySnapshot(room.guest, rawText);
    return;
  }

  // Fast path: guest input relay (guest -> host)
  if (msg.t === 'k' || msg.t === 'kup_all') {
    const room = client.room && rooms.get(client.room);
    if (!room || room.guest !== client || !room.host) return;
    sendToClient(room.host, rawText);
    return;
  }

  // Direct RTT ping/pong
  if (msg.t === 'ping') {
    sendToClient(client, { t: 'pong', ts: msg.ts });
    return;
  }

  switch (msg.t) {
    case 'create': {
      leaveRoom(client);
      if (rooms.size >= MAX_ROOMS) {
        sendToClient(client, { t: 'err', msg: 'Too many active rooms. Try again shortly.' });
        return;
      }
      const code = genCode();
      if (!code) {
        sendToClient(client, { t: 'err', msg: 'Could not generate room code.' });
        return;
      }
      client.name = cleanName(msg.name, 'Host');
      client.ch = Number.isFinite(+msg.ch) ? Math.max(0, +msg.ch | 0) : 0;
      client.rating = Number.isFinite(+msg.rating) ? Math.max(0, +msg.rating | 0) : 1000;
      client.room = code;
      client.role = 'host';
      client.ready = false;

      const room = {
        code,
        host: client,
        guest: null,
        isPublic: !!msg.pub,
        createdAt: Date.now(),
        map: Number.isFinite(+msg.map) ? Math.max(0, +msg.map | 0) : 0,
        inMatch: false,
      };
      rooms.set(code, room);
      sendToClient(client, { t: 'created', code, pub: room.isPublic });
      broadcastStats();
      break;
    }

    case 'join': {
      leaveRoom(client);
      const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase().slice(0, 4) : '';
      if (code.length !== 4) {
        sendToClient(client, { t: 'err', msg: 'Enter a valid 4-letter room code.' });
        return;
      }
      const room = rooms.get(code);
      if (!room) {
        sendToClient(client, { t: 'err', msg: 'Room ' + code + ' not found. Check the code and try again.' });
        return;
      }
      if (room.guest) {
        sendToClient(client, { t: 'err', msg: 'Room ' + code + ' is already full.' });
        return;
      }
      if (room.host === client) return;

      client.name = cleanName(msg.name, 'Guest');
      client.ch = Number.isFinite(+msg.ch) ? Math.max(0, +msg.ch | 0) : 1;
      client.rating = Number.isFinite(+msg.rating) ? Math.max(0, +msg.rating | 0) : 1000;
      client.room = code;
      client.role = 'guest';
      client.ready = false;
      room.guest = client;
      room.isPublic = false;

      sendToClient(client, {
        t: 'joined',
        code,
        map: room.map,
        opp: { name: room.host.name, ch: room.host.ch, rating: room.host.rating },
      });
      sendToClient(room.host, {
        t: 'guest_joined',
        code,
        opp: { name: client.name, ch: client.ch, rating: client.rating },
      });
      broadcastStats();
      break;
    }

    case 'quick': {
      leaveRoom(client);
      client.name = cleanName(msg.name, 'Player');
      client.ch = Number.isFinite(+msg.ch) ? Math.max(0, +msg.ch | 0) : 0;
      client.rating = Number.isFinite(+msg.rating) ? Math.max(0, +msg.rating | 0) : 1000;

      for (let i = quickQueue.length - 1; i >= 0; i--) {
        const c = quickQueue[i];
        if (!isClientOpen(c) || c.room) quickQueue.splice(i, 1);
      }

      if (quickQueue.length > 0 && quickQueue[0] !== client) {
        const opponent = quickQueue.shift();
        pairIntoRoom(opponent, client, true);
      } else {
        quickQueue.push(client);
        sendToClient(client, { t: 'queued' });
        broadcastStats();
      }
      break;
    }

    case 'cancel_quick': {
      removeFromQueue(client);
      sendToClient(client, { t: 'unqueued' });
      broadcastStats();
      break;
    }

    case 'leave': {
      leaveRoom(client, true);
      break;
    }

    case 'stats': {
      broadcastStats();
      break;
    }

    case 'chat_hist': {
      sendToClient(client, { t: 'chat_hist', msgs: chatHistory });
      break;
    }

    case 'chat': {
      const now = Date.now();
      if (client.lastChatAt && now - client.lastChatAt < 350) return;
      client.lastChatAt = now;
      if (typeof msg.name === 'string') client.name = cleanName(msg.name, client.name || 'Player');
      const raw = typeof msg.text === 'string' ? msg.text.replace(/[\r\n\t<>]/g, ' ').trim().slice(0, 180) : '';
      if (!raw) return;
      const scope = msg.scope === 'room' && client.room ? 'room' : 'global';
      const roomCode = typeof msg.roomCode === 'string' ? msg.roomCode.trim().toUpperCase().slice(0, 4) : '';
      const entry = {
        id: nextChatId++,
        from: client.name || 'Player',
        text: raw,
        ts: now,
        scope,
        ...(roomCode.length === 4 ? { roomCode } : {}),
      };
      if (scope === 'room') {
        const room = rooms.get(client.room);
        if (!room) return;
        const payload = JSON.stringify({ t: 'chat', ...entry });
        sendToClient(room.host, payload);
        if (room.guest) sendToClient(room.guest, payload);
      } else {
        chatHistory.push(entry);
        if (chatHistory.length > MAX_CHAT_HISTORY) chatHistory.shift();
        const payload = JSON.stringify({ t: 'chat', ...entry });
        for (const c of allClients) {
          if (isClientOpen(c)) sendToClient(c, payload);
        }
      }
      break;
    }

    default: {
      const room = client.room && rooms.get(client.room);
      if (!room) return;
      const peer = room.host === client ? room.guest : room.host;

      if (msg.t === 'pick') {
        client.ch = Number.isFinite(+msg.ch) ? Math.max(0, +msg.ch | 0) : 0;
      } else if (msg.t === 'map' && room.host === client) {
        room.map = Number.isFinite(+msg.m) ? Math.max(0, +msg.m | 0) : 0;
      } else if (msg.t === 'ready' && room.guest === client) {
        client.ready = !!msg.r;
      } else if (msg.t === 'rate') {
        client.rating = Number.isFinite(+msg.r) ? Math.max(0, +msg.r | 0) : 1000;
      } else if (msg.t === 'start' && room.host === client) {
        room.inMatch = true;
      } else if (msg.t === 'back_lobby') {
        room.inMatch = false;
        if (room.guest) room.guest.ready = false;
      }

      if (peer) sendToClient(peer, rawText);
      break;
    }
  }
}

function makeClient(transport, extra) {
  const client = {
    id: String(nextClientId++),
    transport,
    ws: extra.ws || null,
    res: extra.res || null,
    room: null,
    role: null,
    alive: true,
    closed: false,
    name: 'Player',
    ch: 0,
    rating: 1000,
    ready: false,
    isPublic: false,
    pendingSnap: null,
    snapScheduled: false,
  };
  allClients.add(client);
  return client;
}

// ---------- HTTP server (serves Flickball + /health + SSE fallback) ----------

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.wav': 'audio/wav',
  '.mp3': 'audio/mpeg',
  '.webm': 'video/webm',
};

const server = http.createServer((req, res) => {
  const parsed = new URL(req.url || '/', 'http://localhost');
  const urlPath = parsed.pathname;

  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        ok: true,
        online: allClients.size,
        rooms: rooms.size,
        queue: quickQueue.length,
        uptime: Math.round(process.uptime()),
      })
    );
    return;
  }

  // Fallback transport #1: Server-Sent Events stream (server -> client)
  if (urlPath === '/api/stream' && req.method === 'GET') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    res.flushHeaders && res.flushHeaders();
    const client = makeClient('sse', { res });
    sseClients.set(client.id, client);

    sendToClient(client, {
      t: 'welcome',
      id: client.id,
      transport: 'sse',
      online: allClients.size,
      rooms: rooms.size,
      queue: quickQueue.length,
    });
    broadcastStats();

    const cleanup = () => destroyClient(client);
    req.on('close', cleanup);
    res.on('close', cleanup);
    res.on('error', cleanup);
    return;
  }

  // Fallback transport #2: HTTP POST (client -> server)
  if (urlPath === '/api/send' && req.method === 'POST') {
    const cid = parsed.searchParams.get('id') || '';
    const client = sseClients.get(cid);
    if (!client) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: false, err: 'unknown_client' }));
      return;
    }
    let body = '';
    let aborted = false;
    req.on('data', (chunk) => {
      body += chunk.toString('utf8');
      if (body.length > MAX_PAYLOAD) {
        aborted = true;
        res.writeHead(413);
        res.end();
        req.destroy();
      }
    });
    req.on('end', () => {
      if (aborted) return;
      handleClientMessage(client, body);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
    return;
  }

  let filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
  const resolved = path.resolve(filePath);
  if (!resolved.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.stat(resolved, (err, stat) => {
    if (err || !stat.isFile()) {
      const fallback = path.join(PUBLIC_DIR, 'index.html');
      fs.readFile(fallback, (e2, data) => {
        if (e2) {
          res.writeHead(404, { 'Content-Type': 'text/plain' });
          res.end('Not found. Place Flickball HTML at public/index.html');
          return;
        }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
        res.end(data);
      });
      return;
    }
    const ext = path.extname(resolved).toLowerCase();
    res.writeHead(200, {
      'Content-Type': MIME[ext] || 'application/octet-stream',
      'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600',
    });
    fs.createReadStream(resolved).pipe(res);
  });
});

// ---------- WebSocket server (primary low-latency transport) ----------

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: false,
});

wss.on('connection', (ws) => {
  const client = makeClient('ws', { ws });
  ws._fbAlive = true;

  ws.on('pong', () => {
    client.alive = true;
    ws._fbAlive = true;
  });

  sendToClient(client, {
    t: 'welcome',
    id: client.id,
    transport: 'ws',
    online: allClients.size,
    rooms: rooms.size,
    queue: quickQueue.length,
  });
  broadcastStats();

  ws.on('message', (buf, isBinary) => {
    if (isBinary) return;
    handleClientMessage(client, buf.toString('utf8'));
  });

  ws.on('close', () => destroyClient(client));
  ws.on('error', () => destroyClient(client));
});

// Keep WS & SSE connections alive across mobile networks & PaaS proxies
const heartbeat = setInterval(() => {
  for (const c of allClients) {
    if (c.transport === 'ws' && c.ws) {
      if (c.ws._fbAlive === false) {
        c.ws.terminate();
        destroyClient(c);
        continue;
      }
      c.ws._fbAlive = false;
      try { c.ws.ping(); } catch { c.ws.terminate(); destroyClient(c); }
    } else if (c.transport === 'sse' && c.res) {
      if (c.res.writableEnded || c.res.destroyed) {
        destroyClient(c);
        continue;
      }
      try { c.res.write(': hb\n\n'); } catch { destroyClient(c); }
    }
  }
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Flickball Online server listening on http://localhost:${PORT}`);
});
