import { connect } from 'cloudflare:sockets';

let userID = 'd342d11e-d424-4583-b36e-524ab1f0afa4';
let proxyIP = '';

export default {
  async fetch(request, env, ctx) {
    try {
      userID = env.UUID || userID;
      proxyIP = env.PROXYIP || proxyIP;
      const upgrade = request.headers.get('Upgrade');
      if (!upgrade || upgrade !== 'websocket') {
        const url = new URL(request.url);
        if (url.pathname === `/${userID}`) {
          const host = request.headers.get('Host');
          const p = atob('dmxlc3M=');
          const link = `${p}://${userID}@${host}:443?encryption=none&security=tls&sni=${host}&fp=randomized&type=ws&host=${host}&path=%2F%3Fed%3D2048#Smarty-Worker`;
          return new Response(link, { status: 200, headers: { 'Content-Type': 'text/plain;charset=utf-8' } });
        }
        return new Response('OK', { status: 200 });
      }
      return await handleWS(request);
    } catch (e) {
      return new Response(e.toString(), { status: 500 });
    }
  }
};

async function handleWS(request) {
  const [client, ws] = Object.values(new WebSocketPair());
  ws.accept();
  let remoteSocket = null;
  const earlyData = request.headers.get('sec-websocket-protocol') || '';

  const stream = new ReadableStream({
    start(ctrl) {
      ws.addEventListener('message', e => ctrl.enqueue(e.data));
      ws.addEventListener('close', () => { try { ws.close(); } catch {} ctrl.close(); });
      ws.addEventListener('error', e => ctrl.error(e));
      if (earlyData) {
        try {
          const bin = atob(earlyData.replace(/-/g, '+').replace(/_/g, '/'));
          const buf = new Uint8Array(bin.length);
          for (let i = 0; i < bin.length; i++) buf[i] = bin.charCodeAt(i);
          ctrl.enqueue(buf.buffer);
        } catch {}
      }
    }
  });

  stream.pipeTo(new WritableStream({
    async write(chunk) {
      if (remoteSocket) {
        const w = remoteSocket.writable.getWriter();
        await w.write(chunk);
        w.releaseLock();
        return;
      }
      const buf = new Uint8Array(chunk);
      if (buf.length < 24) return;
      const hex = Array.from(buf.slice(1, 17)).map(b => b.toString(16).padStart(2, '0')).join('');
      const uuid = `${hex.slice(0,8)}-${hex.slice(8,12)}-${hex.slice(12,16)}-${hex.slice(16,20)}-${hex.slice(20)}`;
      if (uuid !== userID) return;

      const optLen = buf[17];
      const portIdx = 18 + optLen + 1;
      const port = (buf[portIdx] << 8) | buf[portIdx + 1];
      const addrType = buf[portIdx + 2];
      let addrIdx = portIdx + 3, addrLen = 0, host = '';

      if (addrType === 1) {
        addrLen = 4;
        host = buf.slice(addrIdx, addrIdx + 4).join('.');
      } else if (addrType === 2) {
        addrLen = buf[addrIdx];
        addrIdx += 1;
        host = new TextDecoder().decode(buf.slice(addrIdx, addrIdx + addrLen));
      } else if (addrType === 3) {
        addrLen = 16;
        const dv = new DataView(chunk, addrIdx, 16);
        host = Array.from({ length: 8 }, (_, i) => dv.getUint16(i * 2).toString(16)).join(':');
      }

      const rawData = chunk.slice(addrIdx + addrLen);
      const resHeader = new Uint8Array([buf[0], 0]);

      const connectTarget = async (targetHost) => {
        const sock = connect({ hostname: targetHost, port });
        remoteSocket = sock;
        const w = sock.writable.getWriter();
        await w.write(rawData);
        w.releaseLock();
        let sentHeader = false;
        sock.readable.pipeTo(new WritableStream({
          async write(data) {
            if (ws.readyState !== 1) return;
            if (!sentHeader) {
              ws.send(await new Blob([resHeader, data]).arrayBuffer());
              sentHeader = true;
            } else {
              ws.send(data);
            }
          },
          close() { try { ws.close(); } catch {} }
        })).catch(() => { try { ws.close(); } catch {} });
      };

      try {
        await connectTarget(host);
      } catch {
        if (proxyIP) await connectTarget(proxyIP);
      }
    }
  })).catch(() => {});

  return new Response(null, { status: 101, webSocket: client });
}
