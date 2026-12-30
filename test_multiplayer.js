/**
 * Automated end-to-end 2-player WebSocket multiplayer test for Flickball Online.
 * Spawns server.js on a test port, runs full room/lobby/gameplay/rematch/quickmatch
 * scenarios, and verifies zero errors.
 */
'use strict';

const assert = require('assert');
const http = require('http');
const { spawn } = require('child_process');
const WebSocket = require('ws');

const TEST_PORT = 3456;
const BASE_HTTP = `http://127.0.0.1:${TEST_PORT}`;
const BASE_WS = `ws://127.0.0.1:${TEST_PORT}`;

function httpGet(path) {
  return new Promise((resolve, reject) => {
    http.get(BASE_HTTP + path, (res) => {
      let data = '';
      res.on('data', (c) => (data += c));
      res.on('end', () => resolve({ status: res.statusCode, body: data }));
    }).on('error', reject);
  });
}

function connectWs() {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(BASE_WS);
    const queue = [];
    const waiters = [];
    ws.on('message', (buf) => {
      const msg = JSON.parse(buf.toString('utf8'));
      const idx = waiters.findIndex((w) => w.pred(msg));
      if (idx !== -1) {
        const w = waiters.splice(idx, 1)[0];
        clearTimeout(w.timer);
        w.resolve(msg);
      } else {
        queue.push(msg);
      }
    });
    ws.waitFor = (pred, label = 'message', timeout = 4000) => {
      const qIdx = queue.findIndex(pred);
      if (qIdx !== -1) return Promise.resolve(queue.splice(qIdx, 1)[0]);
      return new Promise((res, rej) => {
        const timer = setTimeout(() => {
          rej(new Error(`Timed out waiting for ${label}`));
        }, timeout);
        waiters.push({ pred, resolve: res, timer });
      });
    };
    ws.sendJson = (obj) => ws.send(JSON.stringify(obj));
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

async function run() {
  const srv = spawn(process.execPath, ['server.js'], {
    env: { ...process.env, PORT: String(TEST_PORT) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  await new Promise((res, rej) => {
    const timer = setTimeout(() => rej(new Error('Server failed to start')), 5000);
    srv.stdout.on('data', (chunk) => {
      if (chunk.toString().includes('listening')) {
        clearTimeout(timer);
        res();
      }
    });
    srv.stderr.on('data', (chunk) => process.stderr.write(chunk));
  });

  try {
    // 1. HTTP checks
    const health = await httpGet('/health');
    assert.strictEqual(health.status, 200);
    const hj = JSON.parse(health.body);
    assert.strictEqual(hj.ok, true);
    const page = await httpGet('/');
    assert.strictEqual(page.status, 200);
    assert(page.body.includes('ws-multiplayer'), 'index.html should contain ws-multiplayer');
    assert(!page.body.includes('peerjs'), 'index.html should not load PeerJS CDN');
    console.log('✓ HTTP /health and / serving OK');

    // 2. Connect 2 players (Host + Guest)
    const host = await connectWs();
    const guest = await connectWs();
    const hw = await host.waitFor((m) => m.t === 'welcome', 'host welcome');
    const gw = await guest.waitFor((m) => m.t === 'welcome', 'guest welcome');
    assert(hw.id !== gw.id);
    console.log('✓ Two WebSocket players connected');

    // 3. Ping / Pong
    host.sendJson({ t: 'ping', ts: 12345 });
    const pong = await host.waitFor((m) => m.t === 'pong', 'pong');
    assert.strictEqual(pong.ts, 12345);
    console.log('✓ Server RTT ping/pong OK');

    // 4. Create public room & verify open rooms broadcast
    host.sendJson({ t: 'create', name: 'Striker', ch: 4, rating: 1250, map: 2, pub: true });
    const created = await host.waitFor((m) => m.t === 'created', 'created');
    assert.strictEqual(created.code.length, 4);
    const statsMsg = await guest.waitFor(
      (m) => m.t === 'stats' && Array.isArray(m.openRooms) && m.openRooms.some((r) => r.code === created.code),
      'open rooms stats'
    );
    assert.strictEqual(statsMsg.openRooms[0].host, 'Striker');
    console.log(`✓ Room ${created.code} created & listed publicly`);

    // 5. Invalid room code error
    const third = await connectWs();
    third.sendJson({ t: 'join', code: 'ZZZZ', name: 'Ghost' });
    const errMsg = await third.waitFor((m) => m.t === 'err', 'invalid room err');
    assert(errMsg.msg.includes('not found'));
    console.log('✓ Invalid room code rejected cleanly');

    // 6. Guest joins room
    guest.sendJson({ t: 'join', code: created.code, name: 'Keeper', ch: 9, rating: 1180 });
    const joined = await guest.waitFor((m) => m.t === 'joined', 'guest joined');
    const hostGotGuest = await host.waitFor((m) => m.t === 'guest_joined', 'host got guest');
    assert.strictEqual(joined.opp.name, 'Striker');
    assert.strictEqual(hostGotGuest.opp.name, 'Keeper');
    assert.strictEqual(joined.map, 2);
    console.log('✓ Guest joined room & exchanged profiles');

    // 7. Full room rejects 3rd player
    third.sendJson({ t: 'join', code: created.code, name: 'Late' });
    const fullErr = await third.waitFor((m) => m.t === 'err', 'full room err');
    assert(fullErr.msg.includes('full'));
    console.log('✓ 3rd player blocked from full 1v1 room');

    // 8. Lobby sync (pick, map, goals, ready, start)
    guest.sendJson({ t: 'pick', ch: 12 });
    const pick = await host.waitFor((m) => m.t === 'pick', 'pick');
    assert.strictEqual(pick.ch, 12);

    host.sendJson({ t: 'goals', n: 7 });
    const goals = await guest.waitFor((m) => m.t === 'goals', 'goals');
    assert.strictEqual(goals.n, 7);

    guest.sendJson({ t: 'ready', r: true });
    const ready = await host.waitFor((m) => m.t === 'ready', 'ready');
    assert.strictEqual(ready.r, true);

    host.sendJson({ t: 'start', map: 2, max: 7, ch: [4, 12], names: ['Striker', 'Keeper'] });
    const start = await guest.waitFor((m) => m.t === 'start', 'start');
    assert.strictEqual(start.max, 7);
    console.log('✓ Lobby ball pick, goals, ready & start synced');

    // 9. Gameplay input (guest -> host) and state snapshot (host -> guest)
    guest.sendJson({ t: 'k', a: 'r', d: 1 });
    const keyIn = await host.waitFor((m) => m.t === 'k', 'guest key');
    assert.strictEqual(keyIn.a, 'r');
    assert.strictEqual(keyIn.d, 1);

    guest.sendJson({ t: 'kup_all' });
    await host.waitFor((m) => m.t === 'kup_all', 'kup_all');

    host.sendJson({
      t: 's', q: 1, ev: [],
      p: [{ x: 300, y: 436, score: 1 }, { x: 980, y: 436, score: 0 }],
      b: { x: 640, y: 210, vx: 8.5, vy: -3.2 },
      g: { state: 'play', tick: 12, goalT: 0, winner: -1, map: 2, max: 7, orbs: [], pa: [], rg: [], walls: [], pads: [] },
    });
    const snap = await guest.waitFor((m) => m.t === 's', 'state snap');
    assert.strictEqual(snap.b.x, 640);
    assert.strictEqual(snap.p[0].score, 1);
    console.log('✓ Real-time input & state snapshot relay OK');

    // 10. Emote, rematch ask & back to lobby
    guest.sendJson({ t: 'emo', e: 1 });
    const emo = await host.waitFor((m) => m.t === 'emo', 'emote');
    assert.strictEqual(emo.e, 1);

    guest.sendJson({ t: 'rem' });
    await host.waitFor((m) => m.t === 'rem', 'rematch ask');

    host.sendJson({ t: 'back_lobby' });
    await guest.waitFor((m) => m.t === 'back_lobby', 'back lobby');
    console.log('✓ Emotes, rematch request & back-to-lobby OK');

    // 11. Guest disconnect keeps host room alive
    guest.close();
    const guestLeft = await host.waitFor((m) => m.t === 'peer_left', 'guest left');
    assert.strictEqual(guestLeft.role, 'guest');
    console.log('✓ Guest disconnect handled & host kept in room');

    // 12. Quick Match auto-pairing
    host.sendJson({ t: 'quick', name: 'Alice', ch: 0, rating: 1000 });
    await host.waitFor((m) => m.t === 'queued', 'queued');
    third.sendJson({ t: 'quick', name: 'Bob', ch: 2, rating: 1050 });
    const hq = await host.waitFor((m) => m.t === 'created' && m.quick, 'quick host');
    const tq = await third.waitFor((m) => m.t === 'joined' && m.quick, 'quick guest');
    assert.strictEqual(hq.code, tq.code);
    assert.strictEqual(tq.opp.name, 'Alice');
    console.log(`✓ Quick Match auto-paired Alice & Bob in room ${hq.code}`);

    assert(!page.body.includes('lovable.app'), 'index.html should not contain lovable.app link');

    // 14. Built-in Friends Chat + history
    host.sendJson({ t: 'chat', name: 'Alice', text: 'yo 1v1 me!', scope: 'global', roomCode: hq.code });
    const cMsg = await third.waitFor((m) => m.t === 'chat' && m.text === 'yo 1v1 me!', 'global chat');
    assert.strictEqual(cMsg.from, 'Alice');
    assert.strictEqual(cMsg.roomCode, hq.code);
    third.sendJson({ t: 'chat_hist' });
    const cHist = await third.waitFor((m) => m.t === 'chat_hist', 'chat history');
    assert(cHist.msgs.some((m) => m.text === 'yo 1v1 me!'));
    console.log('✓ Built-in Friends Chat & history OK');

    // 13. Host disconnect notifies guest
    host.close();
    const hostLeft = await third.waitFor((m) => m.t === 'peer_left', 'host left');
    assert.strictEqual(hostLeft.role, 'host');
    third.close();
    console.log('✓ Host disconnect notifies guest cleanly');

    console.log('\n🎉 ALL 14 MULTIPLAYER & CHAT TESTS PASSED!');
  } finally {
    srv.kill('SIGTERM');
  }
}

run().catch((err) => {
  console.error('❌ TEST FAILED:', err);
  process.exit(1);
});
