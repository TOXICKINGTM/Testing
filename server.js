import express from 'express';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const LBHUB_ORIGIN = (process.env.LBHUB_UPSTREAM || 'https://lbhubrwa.vercel.app').replace(/\/+$/, '');
const BACKEND_ORIGINS = [
  (process.env.LB_BACKEND_1 || 'https://lbhubackend.vercel.app').replace(/\/+$/, ''),
  (process.env.LB_BACKEND_2 || 'https://lb-backend-ef81fa5a5e0c.herokuapp.com').replace(/\/+$/, ''),
];
const SLW_LEGACY_ORIGIN = (process.env.L2R_API_UPSTREAM || 'https://gbstudyselectionway.pages.dev').replace(/\/+$/, '');
const PORT = Number(process.env.PORT) || 3000;
const INDEX_FILE = path.join(__dirname, 'index.html');

const ALLOWED_HOST_PATTERNS = [
  /^lbhubrwa\.vercel\.app$/i,
  /^lbhub8978\.github\.io$/i,
  /^lbhubackend\.vercel\.app$/i,
  /^lb-backend-ef81fa5a5e0c\.herokuapp\.com$/i,
  /^gdgoenkaratia\.com$/i,
  /^gbstudyselectionway\.pages\.dev$/i,
  /^selectionwayserver(?:-proxy2)?\.hranker\.com$/i,
  /^rozgarapinew\.teachx\.in$/i,
  /^[a-z0-9-]+\.classx\.co\.in$/i,
  /^player[0-9]*\.lbhub[0-9]*\.workers\.dev$/i,
];

function isAllowedUrl(rawUrl) {
  try {
    const u = new URL(rawUrl);
    if (u.protocol !== 'https:' && u.protocol !== 'http:') return false;
    return ALLOWED_HOST_PATTERNS.some((rx) => rx.test(u.hostname));
  } catch {
    return false;
  }
}

function isSafePublicMediaUrl(rawUrl) {
  try {
    const u = new URL(rawUrl);
    if (u.protocol !== 'https:' && u.protocol !== 'http:') return false;
    const h = u.hostname.toLowerCase();
    if (
      h === 'localhost' ||
      h === '127.0.0.1' ||
      h === '0.0.0.0' ||
      h === '::1' ||
      h.endsWith('.local') ||
      h.endsWith('.internal') ||
      /^10\./.test(h) ||
      /^192\.168\./.test(h) ||
      /^172\.(1[6-9]|2\d|3[01])\./.test(h) ||
      /^169\.254\./.test(h)
    ) {
      return false;
    }
    return true;
  } catch {
    return false;
  }
}

function pickStreamReferer(urlStr) {
  const lower = urlStr.toLowerCase();
  if (lower.includes('classx.co.in') || lower.includes('appx') || lower.includes('akamai.net.in')) {
    return 'https://appx-play.akamai.net.in/';
  }
  if (lower.includes('workers.dev')) {
    return `${LBHUB_ORIGIN}/`;
  }
  return '';
}

function rewriteM3u8(body, baseUrl) {
  const lines = body.split(/\r?\n/);
  return lines
    .map((line) => {
      const trimmed = line.trim();
      if (!trimmed) return line;
      if (trimmed.startsWith('#')) {
        return line.replace(/URI="([^"]+)"/gi, (_m, uri) => {
          try {
            const abs = new URL(uri, baseUrl).toString();
            return `URI="/api/stream?url=${encodeURIComponent(abs)}"`;
          } catch {
            return `URI="${uri}"`;
          }
        });
      }
      try {
        const abs = new URL(trimmed, baseUrl).toString();
        return `/api/stream?url=${encodeURIComponent(abs)}`;
      } catch {
        return line;
      }
    })
    .join('\n');
}

const app = express();
app.use(express.json({ limit: '2mb' }));

const sendIndex = (_req, res) => {
  res.setHeader('cache-control', 'no-store');
  res.sendFile(INDEX_FILE);
};

app.get('/', sendIndex);
app.get('/index.html', sendIndex);

async function forwardRequest(targetUrl, req, res, extraHeaders = {}) {
  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });

  const headers = {
    accept: req.headers.accept || 'application/json, */*',
    ...extraHeaders,
  };
  if (req.headers['x-device-id']) {
    headers['x-device-id'] = String(req.headers['x-device-id']);
  }

  const init = {
    method: req.method,
    headers,
    signal: ac.signal,
  };

  if (req.method === 'POST' || req.method === 'PUT') {
    headers['content-type'] = 'application/json';
    init.body = JSON.stringify(req.body ?? {});
  }

  const upstreamRes = await fetch(targetUrl, init);
  const contentType = upstreamRes.headers.get('content-type') || 'application/json; charset=utf-8';
  const text = await upstreamRes.text();

  res.status(upstreamRes.status);
  res.setHeader('content-type', contentType);
  res.setHeader('cache-control', 'no-store');
  return res.send(text);
}

// 1. Proxy static batch JSONs from lbhub8978.github.io/batches/...
app.get('/api/gh/*', async (req, res) => {
  const subPath = req.params[0].replace(/^\/+/, '');
  const target = `https://lbhub8978.github.io/batches/${subPath}`;
  if (!isAllowedUrl(target)) {
    return res.status(400).json({ error: 'Invalid path' });
  }
  try {
    await forwardRequest(target, req, res);
  } catch (err) {
    console.error('GH proxy error:', err?.message || err);
    res.status(502).json({ error: 'Failed to load batch list' });
  }
});

// 2. Proxy lbhubrwa.vercel.app Next.js API routes (/api/nt/*, /api/mj/*, /api/vd*)
app.all('/api/lb/*', async (req, res) => {
  const subPath = req.originalUrl.replace(/^\/api\/lb\//, '');
  const target = `${LBHUB_ORIGIN}/api/${subPath}`;
  if (!isAllowedUrl(target)) {
    return res.status(400).json({ error: 'Invalid path' });
  }
  try {
    await forwardRequest(target, req, res);
  } catch (err) {
    console.error('LBHub proxy error:', err?.message || err);
    res.status(502).json({ error: 'Upstream request failed' });
  }
});

// 3. Proxy lbhubackend (with Heroku fallback)
app.all('/api/backend/*', async (req, res) => {
  const subPath = req.originalUrl.replace(/^\/api\/backend\//, '');
  const deviceId = String(req.headers['x-device-id'] || 'device-webclient01');
  let lastStatus = 502;
  let lastBody = JSON.stringify({ error: 'All backend servers failed' });
  let lastType = 'application/json; charset=utf-8';

  for (const origin of BACKEND_ORIGINS) {
    const target = `${origin}/api/${subPath}`;
    if (!isAllowedUrl(target)) continue;

    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), 12000);
    try {
      const headers = {
        accept: 'application/json, */*',
        'x-device-id': deviceId,
      };
      const init = { method: req.method, headers, signal: ac.signal };
      if (req.method === 'POST' || req.method === 'PUT') {
        headers['content-type'] = 'application/json';
        init.body = JSON.stringify(req.body ?? {});
      }
      const r = await fetch(target, init);
      clearTimeout(timer);
      lastStatus = r.status;
      lastType = r.headers.get('content-type') || lastType;
      lastBody = await r.text();
      if (r.status < 500 || r.status === 511) {
        res.status(r.status);
        res.setHeader('content-type', lastType);
        res.setHeader('cache-control', 'no-store');
        return res.send(lastBody);
      }
    } catch (err) {
      clearTimeout(timer);
      console.warn(`Backend ${origin} error:`, err?.message || err);
    }
  }

  res.status(lastStatus);
  res.setHeader('content-type', lastType);
  res.setHeader('cache-control', 'no-store');
  return res.send(lastBody);
});

// 4. Proxy Selection Way (gdgoenkaratia.com)
app.all('/api/slw/*', async (req, res) => {
  const subPath = req.originalUrl.replace(/^\/api\/slw\//, '');
  const target = `https://gdgoenkaratia.com/api/${subPath}`;
  try {
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), 12000);
    const init = {
      method: req.method,
      headers: { accept: 'application/json, */*' },
      signal: ac.signal,
    };
    if (req.method === 'POST') {
      init.headers['content-type'] = 'application/json';
      init.body = JSON.stringify(req.body ?? {});
    }
    const r = await fetch(target, init);
    clearTimeout(timer);
    const body = await r.text();
    res.status(r.status);
    res.setHeader('content-type', r.headers.get('content-type') || 'application/json');
    res.setHeader('cache-control', 'no-store');
    return res.send(body);
  } catch (err) {
    return res.status(504).json({ error: 'Selection Way API unreachable from server', detail: err?.message });
  }
});

// 5. Generic allowlisted JSON/TeachX proxy
app.get('/api/fetch', async (req, res) => {
  const target = String(req.query.url || '');
  if (!isAllowedUrl(target)) {
    return res.status(400).json({ error: 'URL not allowed' });
  }
  const extra = {};
  if (req.query.teachx === '1') {
    extra['auth-key'] = 'appxapi';
    extra['client-service'] = 'Appx';
    extra['source'] = 'website';
  }
  try {
    await forwardRequest(target, req, res, extra);
  } catch (err) {
    console.error('Fetch proxy error:', err?.message || err);
    res.status(502).json({ error: 'Upstream request failed' });
  }
});

// 6. Universal HLS / MP4 stream proxy (CORS + Referer + Range + M3U8 rewrite)
app.get('/api/stream', async (req, res) => {
  const target = String(req.query.url || '');
  if (!isSafePublicMediaUrl(target)) {
    return res.status(400).json({ error: 'Invalid media URL' });
  }
  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });
  try {
    const headers = {
      accept: req.headers.accept || '*/*',
      'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36',
    };
    if (req.headers.range) headers.range = String(req.headers.range);
    if (req.headers['if-range']) headers['if-range'] = String(req.headers['if-range']);
    const ref = pickStreamReferer(target);
    if (ref) {
      headers.referer = ref;
      headers.origin = ref.replace(/\/$/, '');
    }

    const upstreamRes = await fetch(target, { headers, signal: ac.signal, redirect: 'follow' });
    const ct = (upstreamRes.headers.get('content-type') || '').toLowerCase();
    const finalUrl = upstreamRes.url || target;
    const isPlaylist =
      ct.includes('mpegurl') ||
      /\.m3u8(\?|$)/i.test(finalUrl) ||
      /\.m3u8(\?|$)/i.test(target);

    res.setHeader('access-control-allow-origin', '*');
    res.setHeader('cache-control', 'no-store');

    if (isPlaylist && upstreamRes.ok) {
      const text = await upstreamRes.text();
      res.status(upstreamRes.status);
      res.setHeader('content-type', 'application/vnd.apple.mpegurl; charset=utf-8');
      return res.send(rewriteM3u8(text, finalUrl));
    }

    res.status(upstreamRes.status);
    for (const key of ['content-type', 'content-length', 'content-range', 'accept-ranges']) {
      const val = upstreamRes.headers.get(key);
      if (val) res.setHeader(key, val);
    }
    if (!upstreamRes.body) return res.end();
    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    console.error('Stream proxy error:', err?.message || err);
    return res.status(502).json({ error: 'Stream fetch failed' });
  }
});

// 7. Root /video proxy for gbstudyselectionway.pages.dev HLS/MP4 playlists
app.use('/video', async (req, res) => {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return res.status(405).json({ error: 'Method not allowed' });
  }
  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });
  try {
    const targetUrl = new URL(req.originalUrl, SLW_LEGACY_ORIGIN);
    const upstreamHeaders = {};
    for (const key of ['accept', 'range', 'if-range']) {
      if (req.headers[key]) upstreamHeaders[key] = req.headers[key];
    }
    const upstreamRes = await fetch(targetUrl.toString(), {
      method: req.method,
      headers: upstreamHeaders,
      signal: ac.signal,
    });
    res.status(upstreamRes.status);
    for (const key of ['content-type', 'content-length', 'content-range', 'accept-ranges']) {
      const val = upstreamRes.headers.get(key);
      if (val) res.setHeader(key, val);
    }
    res.setHeader('access-control-allow-origin', '*');
    res.setHeader('cache-control', 'no-store');
    if (req.method === 'HEAD' || !upstreamRes.body) return res.end();
    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    return res.status(502).json({ error: 'Video proxy failed' });
  }
});

// 8. Legacy Selection Way proxy (gbstudyselectionway.pages.dev)
app.use('/legacy', async (req, res) => {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return res.status(405).json({ error: 'Method not allowed' });
  }
  const ac = new AbortController();
  res.on('close', () => {
    if (!res.writableEnded) ac.abort();
  });
  try {
    const safePath = '/' + req.originalUrl.replace(/^\/legacy\/?/, '');
    const targetUrl = new URL(safePath, SLW_LEGACY_ORIGIN);
    const upstreamHeaders = {};
    for (const key of ['accept', 'range', 'if-range']) {
      if (req.headers[key]) upstreamHeaders[key] = req.headers[key];
    }
    const upstreamRes = await fetch(targetUrl.toString(), {
      method: req.method,
      headers: upstreamHeaders,
      signal: ac.signal,
    });
    res.status(upstreamRes.status);
    for (const key of ['content-type', 'content-length', 'content-range', 'accept-ranges']) {
      const val = upstreamRes.headers.get(key);
      if (val) res.setHeader(key, val);
    }
    res.setHeader('access-control-allow-origin', '*');
    res.setHeader('cache-control', 'no-store');
    if (req.method === 'HEAD' || !upstreamRes.body) return res.end();
    await pipeline(Readable.fromWeb(upstreamRes.body), res);
  } catch (err) {
    if (err?.name === 'AbortError' || ac.signal.aborted || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    return res.status(502).json({ error: 'Upstream request failed' });
  }
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`Server listening on http://0.0.0.0:${PORT}`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
  if (typeof server.closeAllConnections === 'function') {
    server.closeAllConnections();
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
