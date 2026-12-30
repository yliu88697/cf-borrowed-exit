import { connect } from 'cloudflare:sockets';

const PLACEHOLDER_UUID = '00000000-0000-4000-8000-000000000000';

function uuidToBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  const bytes = new Uint8Array(16);
  for (let i = 0; i < 16; i++) {
    bytes[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

function parseHeader(chunk, uuid) {
  if (chunk.length < 18) return { error: 'short header' };
  const version = chunk[0];
  const expected = uuidToBytes(uuid);
  for (let i = 0; i < 16; i++) {
    if (chunk[1 + i] !== expected[i]) return { error: 'uuid mismatch' };
  }
  const optLen = chunk[17];
  let offset = 18 + optLen;
  if (chunk.length < offset + 3) return { error: 'short command' };
  const command = chunk[offset];
  if (command !== 1) return { error: 'unsupported command' };
  offset += 1;
  const port = (chunk[offset] << 8) | chunk[offset + 1];
  offset += 2;
  const addrType = chunk[offset];
  offset += 1;
  let hostname = '';
  if (addrType === 1) {
    hostname = Array.from(chunk.slice(offset, offset + 4)).join('.');
    offset += 4;
  } else if (addrType === 2) {
    const len = chunk[offset];
    offset += 1;
    hostname = new TextDecoder().decode(chunk.slice(offset, offset + len));
    offset += len;
  } else if (addrType === 3) {
    const parts = [];
    for (let i = 0; i < 8; i++) {
      parts.push(((chunk[offset + i * 2] << 8) | chunk[offset + i * 2 + 1]).toString(16));
    }
    hostname = '[' + parts.join(':') + ']';
    offset += 16;
  } else {
    return { error: 'bad address type' };
  }
  return { version, hostname, port, dataOffset: offset };
}

async function dialDirect(hostname, port) {
  const socket = connect({ hostname, port });
  await socket.opened;
  return socket;
}

async function dialViaProxyIp(proxyIp, hostname, port) {
  let host = proxyIp;
  let proxyPort = 443;
  const match = proxyIp.match(/^(.+):(\d+)$/);
  if (match && !proxyIp.startsWith('[')) {
    host = match[1];
    proxyPort = parseInt(match[2], 10);
  }
  const socket = connect({ hostname: host, port: proxyPort });
  await socket.opened;
  const writer = socket.writable.getWriter();
  const encoder = new TextEncoder();
  const target = hostname.replace(/^\[|\]$/g, '');
  await writer.write(encoder.encode(
    'CONNECT ' + target + ':' + port + ' HTTP/1.1\r\n' +
    'Host: ' + target + ':' + port + '\r\n' +
    'Proxy-Connection: keep-alive\r\n\r\n'
  ));
  writer.releaseLock();
  return socket;
}

export default {
  async fetch(request, env) {
    const uuid = env.UUID || PLACEHOLDER_UUID;
    const proxyIp = env.PROXYIP || '';
    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('OK', { status: 200 });
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    try { server.binaryType = 'arraybuffer'; } catch (e) {}
    let remoteSocket = null;
    let headerParsed = false;
    server.addEventListener('message', async (event) => {
      try {
        const raw = event.data instanceof Blob ? await event.data.arrayBuffer() : event.data;
        const chunk = typeof raw === 'string' ? new TextEncoder().encode(raw) : new Uint8Array(raw);
        if (!headerParsed) {
          headerParsed = true;
          const parsed = parseHeader(chunk, uuid);
          if (parsed.error) { server.close(1008, parsed.error); return; }
          const { version, hostname, port, dataOffset } = parsed;
          try {
            remoteSocket = await dialDirect(hostname, port);
          } catch (e) {
            if (!proxyIp) throw e;
            remoteSocket = await dialViaProxyIp(proxyIp, hostname, port);
          }
          server.send(new Uint8Array([version, 0]));
          const writer = remoteSocket.writable.getWriter();
          if (chunk.length > dataOffset) await writer.write(chunk.slice(dataOffset));
          writer.releaseLock();
          remoteSocket.readable.pipeTo(new WritableStream({
            write(data) { server.send(data); },
            close() { try { server.close(); } catch (e) {} },
          })).catch(() => { try { server.close(); } catch (e) {} });
        } else if (remoteSocket) {
          const writer = remoteSocket.writable.getWriter();
          await writer.write(chunk);
          writer.releaseLock();
        }
      } catch (e) {
        try { server.close(1011, String(e)); } catch (err) {}
      }
    });
    server.addEventListener('close', () => {
      if (remoteSocket) remoteSocket.close().catch(() => {});
    });
    return new Response(null, { status: 101, webSocket: client });
  },
};
