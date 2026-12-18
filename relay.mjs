// Pool-side relay: GitHub issue comments (UP) -> HashVault stratum -> GitHub issue comments (DOWN)
import net from 'node:net';

const GH = process.env.GH_TOKEN;
const REPO = process.env.REPO;
const UP = process.env.UP_ISSUE || '1';
const DOWN = process.env.DOWN_ISSUE || '2';
const HOST = process.env.POOL_HOST || 'pool.hashvault.pro';
const PORT = Number(process.env.POOL_PORT || 3333);
const WALLET = process.env.WALLET;
const RIGID = process.env.RIGID || 'eu-01';
const MAX_MIN = Number(process.env.MAX_MINUTES || 345);
const API = 'https://api.github.com';
const startedAt = Date.now();
const startedIso = new Date(startedAt).toISOString();
const log = (...a) => console.log(new Date().toISOString(), ...a);

const headers = {
  Authorization: `Bearer ${GH}`,
  Accept: 'application/vnd.github+json',
  'X-GitHub-Api-Version': '2022-11-28',
  'User-Agent': 'bus-relay',
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function api(path, opts = {}) {
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      const r = await fetch(API + path, { ...opts, headers: { ...headers, ...(opts.headers || {}) } });
      if (r.status === 403 || r.status === 429) {
        const remaining = r.headers.get('x-ratelimit-remaining');
        if (remaining === '0') {
          const reset = Number(r.headers.get('x-ratelimit-reset') || 0) * 1000;
          const wait = Math.max(1000, Math.min(reset - Date.now() + 1000, 60000));
          log('rate limited, waiting', wait);
          await sleep(wait);
          continue;
        }
      }
      if (r.status >= 500) {
        await sleep(1000);
        continue;
      }
      return r;
    } catch (e) {
      log('api error', path, e.message);
      await sleep(1000);
    }
  }
  return null;
}

// ---- poster queue for DOWN ----
let posting = Promise.resolve();
function postDown(lines) {
  if (!lines.length) return;
  const body = lines.map((l) => Buffer.from(l, 'utf8').toString('base64')).join('\n');
  posting = posting.then(async () => {
    const r = await api(`/repos/${REPO}/issues/${DOWN}/comments`, {
      method: 'POST',
      body: JSON.stringify({ body }),
    });
    if (!r || !r.ok) log('postDown failed', r && r.status, r && (await r.text()).slice(0, 160));
  });
}

function decodeBody(body) {
  const out = [];
  for (const tok of String(body || '').split(/\s+/)) {
    if (!tok) continue;
    try {
      out.push(Buffer.from(tok, 'base64').toString('utf8'));
    } catch {}
  }
  return out;
}

// ---- pool connection ----
let sock = null;
let sockReady = false;
let lastLoginLine = null;
const pending = [];
let lastPoolData = 0;

function connectPool() {
  const s = net.connect({ host: HOST, port: PORT });
  sock = s;
  sockReady = false;
  let buf = '';
  s.setNoDelay(true);
  s.setKeepAlive(true, 30000);
  s.on('connect', () => {
    sockReady = true;
    log('pool connected');
    s.write(
      JSON.stringify({
        method: 'login',
        params: { login: WALLET, pass: 'x', agent: 'XMRig/6.27.0', rigid: RIGID, algo: ['rx/0'] },
        id: 1,
        jsonrpc: '2.0',
      }) + '\n'
    );
    while (pending.length) s.write(pending.shift() + '\n');
  });
  s.on('data', (d) => {
    lastPoolData = Date.now();
    buf += d.toString('utf8');
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i).trim();
      buf = buf.slice(i + 1);
      if (line) onPoolLine(line);
    }
    if (buf.length > 65536) buf = '';
  });
  s.on('close', () => {
    if (sock === s) {
      sockReady = false;
      sock = null;
      log('pool closed');
      setTimeout(connectPool, 2000);
    }
  });
  s.on('error', (e) => log('pool error', e.message));
}

function onPoolLine(line) {
  let m;
  try {
    m = JSON.parse(line);
  } catch {
    return;
  }
  if (m.id === 999999) return; // our keepalive response
  if (m.method === 'keepalived') return;
  if (m.id === 1 && m.result && m.result.job) lastLoginLine = line;
  postDown([line]);
}

function rewriteId(line, id) {
  try {
    const o = JSON.parse(line);
    o.id = id;
    return JSON.stringify(o);
  } catch {
    return line;
  }
}

async function onMinerLine(line) {
  let m;
  try {
    m = JSON.parse(line);
  } catch {
    return;
  }
  if (m.method === 'login') {
    if (lastLoginLine) postDown([rewriteId(lastLoginLine, m.id ?? 1)]);
    else log('miner login but no cached pool login yet');
    return;
  }
  if (m.method === 'keepalived') return;
  if (sockReady && sock) sock.write(line + '\n');
  else {
    pending.push(line);
    if (pending.length > 32) pending.shift();
  }
}

// ---- UP poller ----
const pollState = { etag: null, lastId: 0, init: false };

async function pollUp() {
  const h = {};
  if (pollState.etag) h['If-None-Match'] = pollState.etag;
  const r = await api(`/repos/${REPO}/issues/${UP}/comments?per_page=100&sort=created&direction=desc`, { headers: h });
  if (!r) return;
  if (r.status === 304) return;
  if (!r.ok) {
    log('pollUp status', r.status);
    await sleep(2000);
    return;
  }
  const etag = r.headers.get('etag');
  if (etag) pollState.etag = etag;
  const arr = await r.json();
  if (!pollState.init) {
    // process anything posted shortly before start (possible pending login)
    const cutoff = new Date(startedAt - 5000).toISOString();
    pollState.lastId = arr.filter((c) => c.created_at < cutoff).reduce((m, c) => Math.max(m, c.id), 0);
    pollState.init = true;
  }
  const fresh = arr.filter((c) => c.id > pollState.lastId).sort((a, b) => a.id - b.id);
  if (!fresh.length) return;
  pollState.lastId = Math.max(pollState.lastId, ...fresh.map((c) => c.id));
  for (const c of fresh) {
    for (const line of decodeBody(c.body)) await onMinerLine(line);
  }
}

// ---- main ----
log('relay start', REPO, 'up=' + UP, 'down=' + DOWN, 'rig=' + RIGID, 'max=' + MAX_MIN + 'min');
connectPool();
setInterval(() => {
  if (sockReady && sock) sock.write(JSON.stringify({ method: 'keepalived', id: 999999, jsonrpc: '2.0' }) + '\n');
}, 30000).unref();
// watchdog: if pool silent for 3 minutes, reconnect
setInterval(() => {
  if (sockReady && sock && Date.now() - lastPoolData > 180000) {
    log('pool silent, reconnecting');
    try { sock.destroy(); } catch {}
  }
}, 30000).unref();

while (Date.now() - startedAt < MAX_MIN * 60000) {
  await pollUp();
  await sleep(500);
}
log('max minutes reached, exiting');
process.exit(0);
