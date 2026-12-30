# Flickball Online (Real 1v1 Multiplayer)

Your Flickball game upgraded with a **real Node.js WebSocket multiplayer server** — works across Wi-Fi, mobile data, and different networks where PeerJS/WebRTC kept failing.

## What Was Fixed
1. **Replaced flaky PeerJS/WebRTC** with a real TCP/WSS WebSocket server (`server.js`) — no NAT/firewall/mobile-data connection failures.
2. **Removed head-of-line WebRTC lag** — sends clean 30 Hz state snapshots with full keyframes every ~2s and server-side backpressure dropping stale frames.
3. **Full game state synced** — walls, barriers, launch pads, portals, rings, map rotations, goal limit, sudden death, dark/giant/tiny/freeze timers, chat bubbles (properly clearing), cutscenes, emotes, ball type, and local trail rebuilding.
4. **Input bugs fixed** — `ShiftLeft` no longer triggers your special by mistake; tab-switch/blur releases held keys; host handles guest inputs directly (no fragile fake `KeyboardEvent`s); mobile touch controls work for guests too!
5. **Real lobby & rematch flow** — nicknames, Quick Match queue, public open rooms list, 4-letter room codes + `?room=XXXX` invite links, First-to-X goals selector, proper **Game Over screen for guests**, **Ask for rematch**, and **Back to lobby**.

## Run Locally (2 Commands)
```bash
npm install
npm start
```
Open **http://localhost:3000** in two tabs (or two devices on the same Wi-Fi using your PC's IP) → click **Play Online**!

Run the automated 2-player test suite anytime:
```bash
npm test
```

## Deploy Free Online (Play Anywhere With Friends!)
### Option A: Render (Easiest, Free)
1. Push this `flickball-online` folder to a GitHub repo.
2. Go to [render.com](https://render.com) → **New → Web Service** (or **Blueprint** — `render.yaml` is already included!).
3. Pick your repo and deploy.
4. Share the live `https://your-app.onrender.com` link with your friend — click **Play Online → Create Room** (or **⚡ Quick Match**) and play!

### Option B: Railway
1. Push this folder to GitHub.
2. Go to [railway.app](https://railway.app) → **New Project → Deploy from GitHub**.
3. It detects `npm start` automatically and gives you a live HTTPS/WSS URL.

### Hosting the HTML Separately?
If you ever host `public/index.html` on Netlify / GitHub Pages separately from `server.js`, just add this line right before `<script id="ws-multiplayer">`:
```html
<script>window.FLICKBALL_SERVER_URL = "wss://your-app.onrender.com";</script>
```

## Controls (Online 1v1)
- **Move:** `A`/`D` or `←`/`→`
- **Jump (up to 3x):** `W`, `↑`, or `Space`
- **Dive (in air):** `S` or `↓`
- **Special:** `Q`, `E`, or `Right Shift`
- **Emotes:** `1` (GG) · `2` (WOW!) · `3` (OOPS)
- **Mute:** `M`
- **Mobile:** On-screen touch buttons work for both host and guest!
