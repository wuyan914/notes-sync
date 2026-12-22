import { connect } from 'cloudflare:sockets';

function uuidBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  if (!/^[0-9a-fA-F]{32}$/.test(hex)) return null;
  const out = new Uint8Array(16);
  for (let i = 0; i < 16; i++) out[i] = parseInt(hex.substr(i * 2, 2), 16);
  return out;
}

function parseVless(buf, expectedUuid) {
  if (buf.length < 18) return null;
  const version = buf[0];
  for (let i = 0; i < 16; i++) if (buf[1 + i] !== expectedUuid[i]) return null;
  let off = 17;
  const addonLen = buf[off++];
  off += addonLen;
  if (buf.length < off + 4) return null;
  const cmd = buf[off++];
  if (cmd !== 1) return null; // TCP only
  const port = (buf[off] << 8) | buf[off + 1]; off += 2;
  const addrType = buf[off++];
  let host = '';
  if (addrType === 1) {
    host = Array.from(buf.slice(off, off + 4)).join('.'); off += 4;
  } else if (addrType === 2) {
    const len = buf[off++];
    host = new TextDecoder().decode(buf.slice(off, off + len)); off += len;
  } else if (addrType === 3) {
    const parts = [];
    for (let i = 0; i < 8; i++) parts.push(((buf[off] << 8) | buf[off + 1]).toString(16)), off += 2;
    host = '[' + parts.join(':') + ']';
  } else return null;
  return { version, host, port, payload: buf.slice(off) };
}

async function handleWs(ws, env) {
  const expected = uuidBytes(env.UUID || '');
  if (!expected) { ws.close(1011, 'config'); return; }
  let headerBuf = new Uint8Array(0);
  let writer = null;
  let dialed = false;
  let queue = Promise.resolve();

  const enqueue = (fn) => { queue = queue.then(fn).catch((e) => { console.error('relay error', e && e.message); try { ws.close(1011, String(e && e.message || e).slice(0, 100)); } catch {} }); };

  async function dial(target) {
    const socket = connect(
      { hostname: env.UR_HOST, port: parseInt(env.UR_PORT, 10) },
      { secureTransport: 'on' }
    );
    writer = socket.writable.getWriter();
    const req = `CONNECT ${target.host}:${target.port} HTTP/1.1\r\nHost: ${target.host}:${target.port}\r\nProxy-Connection: keep-alive\r\n\r\n`;
    await writer.write(new TextEncoder().encode(req));
    const reader = socket.readable.getReader();
    let resp = new Uint8Array(0);
    const dec = new TextDecoder();
    while (true) {
      const { done, value } = await reader.read();
      if (done) throw new Error('upstream closed');
      const merged = new Uint8Array(resp.length + value.length);
      merged.set(resp); merged.set(value, resp.length);
      resp = merged;
      const text = dec.decode(resp);
      const idx = text.indexOf('\r\n\r\n');
      if (idx >= 0) {
        if (!/^HTTP\/1\.[01] 200/.test(text)) throw new Error('connect rejected');
        const leftover = resp.slice(idx + 4);
        // pump upstream -> ws
        (async () => {
          try {
            if (leftover.length) ws.send(leftover);
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;
              ws.send(value);
            }
          } catch {}
          try { ws.close(); } catch {}
        })();
        break;
      }
      if (resp.length > 16384) throw new Error('bad upstream response');
    }
    ws.send(new Uint8Array([target.version, 0]));
    if (target.payload.length) await writer.write(target.payload);
    dialed = true;
  }

  ws.addEventListener('message', async (event) => {
    const raw = event.data instanceof ArrayBuffer ? event.data
      : (event.data && event.data.arrayBuffer ? await event.data.arrayBuffer()
      : new TextEncoder().encode(String(event.data)).buffer);
    const data = new Uint8Array(raw);
    enqueue(async () => {
      if (dialed) { await writer.write(data); return; }
      const merged = new Uint8Array(headerBuf.length + data.length);
      merged.set(headerBuf); merged.set(data, headerBuf.length);
      headerBuf = merged;
      const target = parseVless(headerBuf, expected);
      if (!target) {
        if (headerBuf.length > 4096) throw new Error('bad header');
        return; // wait for more
      }
      await dial(target);
    });
  });
  ws.addEventListener('close', () => { if (writer) writer.close().catch(() => {}); });
  ws.addEventListener('error', () => { if (writer) writer.close().catch(() => {}); });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.headers.get('Upgrade') === 'websocket') {
      if (env.WS_PATH && url.pathname !== env.WS_PATH) {
        return new Response('not found', { status: 404 });
      }
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      server.accept();
      handleWs(server, env);
      return new Response(null, { status: 101, webSocket: client, headers: { Upgrade: 'websocket', Connection: 'Upgrade' } });
    }
    return new Response('notes sync service', {
      headers: { 'content-type': 'text/plain; charset=utf-8' },
    });
  },
};
