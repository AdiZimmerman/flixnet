const express = require('express');
const http = require('http');
const fs = require('fs');
const path = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const LIBRARY = path.join(__dirname, 'library');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const enc = encodeURIComponent;

// ---------- Library ----------
//
// library/
//   barry-lyndon/
//     movie.mp4        (any .mp4 / .m4v name works)
//     en.vtt           (subtitles: en.vtt, fr.vtt, es.vtt, en.forced.vtt ...)
//     poster.jpg       (optional)
//     meta.json        (optional: { "title": "Barry Lyndon", "year": 1975 })

let languageNames = null;
try { languageNames = new Intl.DisplayNames(['en'], { type: 'language' }); } catch {}

function subtitleInfo(file) {
  const [code, ...extra] = file.replace(/\.vtt$/i, '').split('.');
  let name = code;
  try { name = languageNames.of(code) || code; } catch {}
  return { code, label: extra.length ? `${name} (${extra.join(' ')})` : name };
}

function prettify(folder) {
  return folder
    .replace(/[-_.]+/g, ' ')
    .replace(/\b\w/g, (c) => c.toUpperCase());
}

// Re-scanned on every request, so new folders show up without a restart.
function listMovies() {
  if (!fs.existsSync(LIBRARY)) return [];
  return fs
    .readdirSync(LIBRARY, { withFileTypes: true })
    .filter((d) => d.isDirectory() && !d.name.startsWith('.'))
    .map((d) => {
      const dir = path.join(LIBRARY, d.name);
      const files = fs.readdirSync(dir).sort();
      const video = files.find((f) => /\.(mp4|m4v)$/i.test(f));
      if (!video) return null;

      let meta = {};
      try { meta = JSON.parse(fs.readFileSync(path.join(dir, 'meta.json'), 'utf8')); } catch {}

      const base = `/media/${enc(d.name)}/`;
      const poster = files.find((f) => /^poster\.(jpe?g|png|webp)$/i.test(f));
      return {
        id: d.name,
        title: meta.title || prettify(d.name),
        year: meta.year || null,
        video: base + enc(video),
        poster: poster ? base + enc(poster) : null,
        subs: files
          .filter((f) => /\.vtt$/i.test(f))
          .map((f) => ({ url: base + enc(f), ...subtitleInfo(f) })),
      };
    })
    .filter(Boolean)
    .sort((a, b) => a.title.localeCompare(b.title));
}

app.use(express.static(path.join(__dirname, 'public')));
app.use('/media', express.static(LIBRARY)); // handles range requests, so seeking works
app.get('/api/movies', (req, res) => res.json(listMovies()));

// ---------- Sync ----------
//
// Each movie is its own room with its own playback state, so two people
// only sync when they have the same movie open.

const roomName = (id) => 'movie:' + id;
const states = new Map(); // movie id -> { playing, time, at }

// ---------- Chat identities and history ----------

const ADJECTIVES = ['Swift', 'Quiet', 'Sleepy', 'Brave', 'Cosmic', 'Sneaky', 'Jolly', 'Dapper', 'Mellow', 'Fuzzy', 'Clever', 'Rowdy', 'Gentle', 'Velvet', 'Wandering'];
const ANIMALS = ['Otter', 'Heron', 'Badger', 'Lynx', 'Walrus', 'Falcon', 'Gecko', 'Moose', 'Panda', 'Raven', 'Tortoise', 'Marten', 'Ibis', 'Fox', 'Newt'];
const pick = (list) => list[Math.floor(Math.random() * list.length)];

function randomIdentity() {
  const hue = Math.floor(Math.random() * 360);
  return { name: `${pick(ADJECTIVES)} ${pick(ANIMALS)}`, color: `hsl(${hue}, 70%, 65%)` };
}

// A page reload keeps its name and color by sending them back when it connects.
function identityFor(socket) {
  const a = socket.handshake.auth || {};
  const okName = typeof a.name === 'string' && a.name.length > 0 && a.name.length <= 30;
  const okColor = typeof a.color === 'string' && /^hsl\(\d{1,3}, \d{1,3}%, \d{1,3}%\)$/.test(a.color);
  return okName && okColor ? { name: a.name, color: a.color } : randomIdentity();
}

const history = new Map(); // movie id -> last 50 chat messages
function remember(id, msg) {
  const list = history.get(id) || [];
  list.push(msg);
  if (list.length > 50) list.shift();
  history.set(id, list);
}

function current(id) {
  const s = states.get(id) || { playing: false, time: 0, at: Date.now() };
  const time = s.playing ? s.time + (Date.now() - s.at) / 1000 : s.time;
  return { playing: s.playing, time };
}

function presence() {
  const out = {};
  for (const [name, members] of io.sockets.adapter.rooms) {
    if (name.startsWith('movie:')) out[name.slice(6)] = members.size;
  }
  return out;
}

function leaveRoom(socket) {
  const id = socket.data.movie;
  if (!id) return;
  socket.leave(roomName(id));
  socket.data.movie = null;
  io.to(roomName(id)).emit('system', `${socket.data.name} left`);
  // Last person out: freeze the position so the movie resumes where it was left.
  const left = io.sockets.adapter.rooms.get(roomName(id));
  if (!left || left.size === 0) {
    states.set(id, { playing: false, time: current(id).time, at: Date.now() });
  }
  io.emit('presence', presence());
}

io.on('connection', (socket) => {
  const { name, color } = identityFor(socket);
  socket.data.name = name;
  socket.data.color = color;
  socket.data.lastChat = 0;
  socket.emit('identity', { name, color });
  socket.emit('presence', presence());

  socket.on('join', (id) => {
    if (typeof id !== 'string' || !listMovies().some((m) => m.id === id)) {
      return socket.emit('missing');
    }
    leaveRoom(socket);
    socket.join(roomName(id));
    socket.data.movie = id;
    socket.emit('state', current(id)); // late joiners start where everyone else is
    socket.emit('history', history.get(id) || []);
    socket.to(roomName(id)).emit('system', `${socket.data.name} joined`);
    io.emit('presence', presence());
  });

  socket.on('leave', () => leaveRoom(socket));

  socket.on('control', ({ action, time } = {}) => {
    const id = socket.data.movie;
    if (!id || typeof time !== 'number' || !isFinite(time)) return;
    const prev = current(id);
    const playing = action === 'play' ? true : action === 'pause' ? false : prev.playing;
    states.set(id, { playing, time, at: Date.now() });
    socket.to(roomName(id)).emit('state', current(id));
  });

  socket.on('chat', (text) => {
    const id = socket.data.movie;
    if (!id || typeof text !== 'string') return;
    text = text.trim().slice(0, 500);
    if (!text) return;
    const now = Date.now();
    if (now - socket.data.lastChat < 300) return; // light flood guard
    socket.data.lastChat = now;

    const msg = { name: socket.data.name, color: socket.data.color, text, at: now };
    remember(id, msg);
    io.to(roomName(id)).emit('chat', msg);
  });

  // Clients ask periodically so drift gets corrected.
  socket.on('sync', () => {
    if (socket.data.movie) socket.emit('state', current(socket.data.movie));
  });

  socket.on('disconnect', () => leaveRoom(socket));
});

server.listen(PORT, () => {
  console.log(`Flixnet running at http://localhost:${PORT}`);
  console.log(`Library: ${LIBRARY}`);
});
