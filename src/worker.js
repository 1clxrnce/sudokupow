// Online races: one Room per 5-letter code. A Room remembers what each player last
// sent, hands that to whoever arrives, and passes changes on. It keeps nothing on disk.
import { DurableObject } from "cloudflare:workers";

const CODE = /^[A-HJ-NP-Z2-9]{5}$/, KEY = /^[a-z0-9]{24}$/;
const MAX_PEERS = 6, MAX_BYTES = 2048, MAX_PER_SECOND = 40;

export default {
  async fetch(request, env) {
    const url = new URL(request.url), code = url.pathname.match(/^\/ws\/([^/]+)$/)?.[1];
    if (!code) return env.ASSETS.fetch(request);
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected a WebSocket", { status: 426 });
    const origin = request.headers.get("Origin");
    if (origin && URL.parse(origin)?.host !== url.host) return new Response("Wrong site", { status: 403 });
    if (!CODE.test(code) || !KEY.test(url.searchParams.get("key") ?? "")) return new Response("Bad code", { status: 400 });
    return env.ROOMS.getByName(code).fetch(request);
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rate = new Map();
    // Answered without waking the room, so a waiting host costs nothing.
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  // Sockets that belong to a player; one that was replaced has no attachment.
  players() {
    return this.ctx.getWebSockets().flatMap(ws => { const a = ws.deserializeAttachment(); return a ? [{ ws, ...a }] : []; });
  }

  tell(message, except) {
    const text = JSON.stringify(message);
    for (const p of this.players()) if (p.ws !== except) try { p.ws.send(text); } catch {}
  }

  async fetch(request) {
    // The public id is a hash of the player's private key, so nobody can take over another player's seat.
    const key = new URL(request.url).searchParams.get("key");
    const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(key)));
    const peer = [...hash.slice(0, 8)].map(b => b.toString(16).padStart(2, "0")).join("");
    const all = this.players(), old = all.filter(p => p.peer === peer), others = all.filter(p => p.peer !== peer);
    const [client, server] = Object.values(new WebSocketPair());
    if (others.length >= MAX_PEERS) {
      // Said in a message as well: a close sent before the handshake finishes can get lost.
      server.accept(); server.send('{"t":"full"}'); server.close(4003, "full");
      return new Response(null, { status: 101, webSocket: client });
    }
    this.ctx.acceptWebSocket(server);
    for (const p of old) { p.ws.serializeAttachment(null); try { p.ws.close(4001, "replaced"); } catch {} }
    server.serializeAttachment({ peer, g: old[0]?.g ?? null });
    server.send(JSON.stringify({ t: "all", you: peer, peers: others.map(p => ({ peer: p.peer, g: p.g })) }));
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, text) {
    const me = ws.deserializeAttachment();
    if (!me) return;
    const now = Date.now(), r = this.rate.get(ws) ?? { from: now, n: 0 };
    if (now - r.from > 1000) { r.from = now; r.n = 0; }
    this.rate.set(ws, r);
    if (++r.n > MAX_PER_SECOND || typeof text !== "string" || text.length > MAX_BYTES) return ws.close(4008, "too much");
    let g;
    try { g = JSON.parse(text).g ?? null; } catch { return; }
    ws.serializeAttachment({ peer: me.peer, g });
    this.tell({ t: "is", peer: me.peer, g }, ws);
  }

  gone(ws) {
    const me = ws.deserializeAttachment();
    this.rate.delete(ws);
    if (!me) return;
    ws.serializeAttachment(null);
    this.tell({ t: "bye", peer: me.peer }, ws);
  }

  async webSocketClose(ws) { this.gone(ws); try { ws.close(); } catch {} }
  async webSocketError(ws) { this.gone(ws); }
}
