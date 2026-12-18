// Miner-side bridge: local TCP stratum listener <-> GitHub issue comments
// Config: ghd.json next to this file: { repo, up_issue, down_issue, token, listen_host, listen_port }
const net = require('node:net');
const fs = require('node:fs');
const path = require('node:path');

const conf = JSON.parse(fs.readFileSync(path.join(__dirname, 'ghd.json'), 'utf8'));
const REPO = conf.repo;
const UP = String(conf.up_issue || '1');
const DOWN = String(conf.down_issue || '2');
const GH = conf.token;
const HOST = conf.listen_host || '127.0.0.1';
const PORT = Number(conf.listen_port || 3333);
const API = 'https://api.github.com';
const log = (...a) => console.log(new Date().toISOString(), ...a);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const headers = {
  Authorization: `Bearer ${GH}`,
  Accept: 'application/vnd.github+json',
  'X-GitHub-Api-Version': '2022-11-28',
  'User-Agent': 'bus-ghd',
};

async function api(p, opts = {}) {
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      const r = await fetch(API + p, { ...opts, headers: { ...headers, ...(opts.headers || {}) } });
      if ((r.status === 403 || r.status === 429) && r.headers.get('x-ratelimit-remaining') === '0') {
        const reset = Number(r.headers.get('x-ratelimit-reset') || 0) * 1000;
        const wait = Math.max(1000, Math.min(reset - Date.now() + 1000, 60000));
        log('rate limited, waiting', wait);
        await sleep(wait);
        continue;
      }
      if (r.status >= 500) {
        await sleep(1000);
        continue;
      }
      return r;
    } catch (e) {
      log('api error', p, e.message);
      await sleep(1000);
    }
  }
  return null;
}

let client = null;

function b64decodeLines(body) {
  const out = [];
  for (const tok of String(body || '').split(/\s+/)) {
    if (!tok) continue;
    try {
      out.push(Buffer.from(tok, 'base64').toString('utf8'));
    } catch {}
  }
  return out;
}

async function fetchDown(st) {
  const h = {};
  if (st.etag) h['If-None-Match'] = st.etag;
  const r = await api(`/repos/${REPO}/issues/${DOWN}/comments?per_page=100&sort=created&direction=desc`, { headers: h });
  if (!r) return [];
  if (r.status === 304) return [];
  if (!r.ok) {
    log('pollDown status', r.status);
    await sleep(1500);
    return [];
  }
  const etag = r.headers.get('etag');
  if (etag) st.etag = etag;
  const arr = await r.json();
  const maxId = arr.reduce((m, c) => Math.max(m, c.id), 0);
  if (!st.init) {
    st.lastId = maxId;
    st.init = true;
    return [];
  }
  const fresh = arr.filter((c) => c.id > st.lastId).sort((a, b) => a.id - b.id);
  if (fresh.length) st.lastId = Math.max(st.lastId, ...fresh.map((c) => c.id));
  return fresh;
}

function postUp(line) {
  const body = Buffer.from(line, 'utf8').toString('base64');
  return api(`/repos/${REPO}/issues/${UP}/comments`, { method: 'POST', body: JSON.stringify({ body }) });
}

const server = net.createServer((c) => {
  if (client) {
    try { client.destroy(); } catch {}
  }
  client = c;
  c.setNoDelay(true);
  const st = { etag: null, lastId: 0, init: false, closed: false };
  log('client connected');
  c.on('close', () => {
    st.closed = true;
    if (client === c) client = null;
    log('client closed');
  });
  c.on('error', () => {});
  c.on('end', () => {});

  // outbound queue
  let q = Promise.resolve();
  let loginRetry = null;
  function sendUp(line, isLogin) {
    q = q.then(async () => {
      if (st.closed) return;
      const r = await postUp(line);
      if (!r || !r.ok) {
        log('postUp failed', r && r.status);
      }
    });
    if (isLogin) {
      // retry login if no DOWN message arrives within 4s
      if (loginRetry) clearInterval(loginRetry);
      let tries = 0;
      const seenAt = st.lastMsgAt || 0;
      loginRetry = setInterval(() => {
        if (st.closed || (st.lastMsgAt || 0) > seenAt || tries >= 4) {
          clearInterval(loginRetry);
          loginRetry = null;
          return;
        }
        tries++;
        log('login retry', tries);
        q = q.then(async () => {
          if (!st.closed) await postUp(line);
        });
      }, 4000);
    }
  }

  c.on('data', (d) => {
    for (const raw of d.toString('utf8').split('\n')) {
      const line = raw.trim();
      if (!line) continue;
      let isLogin = false;
      try {
        isLogin = JSON.parse(line).method === 'login';
      } catch {}
      sendUp(line, isLogin);
    }
  });

  (async () => {
    // baseline: ignore everything already in DOWN before this client connected
    while (!st.closed && !st.init) {
      const r = await fetchDown(st);
      if (!st.init) await sleep(300);
      else {
        for (const cm of r) for (const l of b64decodeLines(cm.body)) { try { c.write(l + '\n'); } catch {} }
      }
    }
    while (!st.closed && client === c) {
      const fresh = await fetchDown(st);
      if (fresh.length) {
        st.lastMsgAt = Date.now();
        for (const cm of fresh) {
          for (const l of b64decodeLines(cm.body)) {
            try { c.write(l + '\n'); } catch {}
          }
        }
      }
      await sleep(500);
    }
  })();
});

server.listen(PORT, HOST, () => log('listening on', HOST + ':' + PORT));
