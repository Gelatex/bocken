/**
 * RemoteDesk - Relay Server
 * Deploy på Render som en Web Service (Node.js)
 * 
 * Miljövariabler att sätta i Render:
 *   ADMIN_PASSWORD  → Lösenord för adminpanelen (valfritt)
 */

const http    = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const url     = require("url");
const crypto  = require("crypto");

const PORT = process.env.PORT || 3000;

// Registrerade värddatorer: id → { id, name, password, ws, viewers: Set }
const hosts   = new Map();
// Aktiva viewers: viewerId → { ws, hostId }
const viewers = new Map();

function uid() {
  return crypto.randomBytes(4).toString("hex");
}

function broadcast_host_list() {
  const list = Array.from(hosts.values()).map(h => ({
    id:          h.id,
    name:        h.name,
    hasPassword: !!h.password,
    viewers:     h.viewers.size
  }));
  const msg = JSON.stringify({ type: "host_list", hosts: list });

  // Skicka till alla anslutna viewers
  for (const v of viewers.values()) {
    if (v.ws.readyState === WebSocket.OPEN) {
      v.ws.send(msg);
    }
  }
}

// ─── HTTP-server (hälsocheck + enkel statussida) ───────────────────────────
const httpServer = http.createServer((req, res) => {
  const path = url.parse(req.url).pathname;

  if (path === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      hosts:   hosts.size,
      viewers: viewers.size,
      uptime:  process.uptime()
    }));
    return;
  }

  if (path === "/") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(`<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><title>RemoteDesk Server</title></head>
<body style="font-family:monospace;padding:2rem;background:#111;color:#0f0">
<h1>🖥️ RemoteDesk Relay Server</h1>
<p>Status: <strong>Online</strong></p>
<p>Anslutna värddatorer: <strong>${hosts.size}</strong></p>
<p>Aktiva viewers: <strong>${viewers.size}</strong></p>
<p>Uptime: <strong>${Math.floor(process.uptime())}s</strong></p>
<hr>
<p>WebSocket-endpoint: <code>wss://[denna-url]</code></p>
</body>
</html>`);
    return;
  }

  res.writeHead(404);
  res.end("Not found");
});

// ─── WebSocket-server ───────────────────────────────────────────────────────
const wss = new WebSocketServer({ server: httpServer });

wss.on("connection", (ws, req) => {
  const clientIp = req.headers["x-forwarded-for"] || req.socket.remoteAddress;
  let role   = null;   // "host" | "viewer"
  let selfId = null;

  ws.on("message", (raw) => {
    let data;
    try { data = JSON.parse(raw); }
    catch { return; }

    // ── REGISTRERA VÄRDDATOR ────────────────────────────────────────────────
    if (data.type === "register") {
      const id   = uid();
      const name = (data.name || "Okänd dator").slice(0, 64);
      const pwd  = data.password || "";

      role   = "host";
      selfId = id;

      hosts.set(id, {
        id,
        name,
        password: pwd,
        ws,
        viewers: new Set()
      });

      ws.send(JSON.stringify({ type: "registered", id, name }));
      console.log(`[+] Värddator registrerad: "${name}" (${id}) från ${clientIp}`);
      broadcast_host_list();
      return;
    }

    // ── VIEWER: LISTA DATORER ────────────────────────────────────────────────
    if (data.type === "list") {
      role   = "viewer";
      selfId = uid();
      viewers.set(selfId, { ws, hostId: null });

      const list = Array.from(hosts.values()).map(h => ({
        id:          h.id,
        name:        h.name,
        hasPassword: !!h.password,
        viewers:     h.viewers.size
      }));
      ws.send(JSON.stringify({ type: "host_list", hosts: list }));
      return;
    }

    // ── VIEWER: ANSLUT TILL VÄRDDATOR ────────────────────────────────────────
    if (data.type === "connect") {
      const hostId  = data.hostId;
      const host    = hosts.get(hostId);

      if (!host) {
        ws.send(JSON.stringify({ type: "error", message: "Dator hittades inte." }));
        return;
      }

      if (host.password && host.password !== data.password) {
        ws.send(JSON.stringify({ type: "error", message: "Fel lösenord." }));
        return;
      }

      // Registrera viewer om det inte redan är gjort
      if (!selfId) {
        selfId = uid();
        role   = "viewer";
      }
      viewers.set(selfId, { ws, hostId });
      host.viewers.add(selfId);

      // Meddela host att en viewer anslutit
      if (host.ws.readyState === WebSocket.OPEN) {
        host.ws.send(JSON.stringify({ type: "viewer_joined", viewerId: selfId }));
      }

      ws.send(JSON.stringify({ type: "connected", hostId, hostName: host.name }));
      console.log(`[~] Viewer ${selfId} anslöt till "${host.name}" (${hostId})`);
      broadcast_host_list();
      return;
    }

    // ── VIEWER: KOPPLA BORT FRÅN HOST ────────────────────────────────────────
    if (data.type === "disconnect_host") {
      if (role === "viewer" && selfId) {
        const viewer = viewers.get(selfId);
        if (viewer && viewer.hostId) {
          const host = hosts.get(viewer.hostId);
          if (host) {
            host.viewers.delete(selfId);
            if (host.ws.readyState === WebSocket.OPEN) {
              host.ws.send(JSON.stringify({ type: "viewer_left", viewerId: selfId }));
            }
          }
          viewer.hostId = null;
        }
      }
      return;
    }

    // ── HOST: SKICKAR FRAME TILL SINA VIEWERS ────────────────────────────────
    if (data.type === "frame" && role === "host") {
      const host = hosts.get(selfId);
      if (!host) return;

      const frameMsg = JSON.stringify(data);
      for (const viewerId of host.viewers) {
        const viewer = viewers.get(viewerId);
        if (viewer && viewer.ws.readyState === WebSocket.OPEN) {
          viewer.ws.send(frameMsg);
        }
      }
      return;
    }

    // ── VIEWER: SKICKAR INPUT TILL HOST ──────────────────────────────────────
    const inputTypes = new Set([
      "mousemove", "mousedown", "mouseup", "click",
      "dblclick", "scroll", "keydown", "keyup"
    ]);

    if (inputTypes.has(data.type) && role === "viewer" && selfId) {
      const viewer = viewers.get(selfId);
      if (!viewer || !viewer.hostId) return;

      const host = hosts.get(viewer.hostId);
      if (host && host.ws.readyState === WebSocket.OPEN) {
        host.ws.send(JSON.stringify(data));
      }
      return;
    }

    // ── PONG ─────────────────────────────────────────────────────────────────
    if (data.type === "pong") return;
  });

  ws.on("close", () => {
    if (role === "host" && selfId) {
      const host = hosts.get(selfId);
      if (host) {
        // Meddela alla viewers att hosten kopplade bort
        for (const viewerId of host.viewers) {
          const viewer = viewers.get(viewerId);
          if (viewer && viewer.ws.readyState === WebSocket.OPEN) {
            viewer.ws.send(JSON.stringify({ type: "host_disconnected" }));
            viewer.hostId = null;
          }
        }
        console.log(`[-] Värddator frånkopplad: "${host.name}" (${selfId})`);
        hosts.delete(selfId);
        broadcast_host_list();
      }

    } else if (role === "viewer" && selfId) {
      const viewer = viewers.get(selfId);
      if (viewer && viewer.hostId) {
        const host = hosts.get(viewer.hostId);
        if (host) {
          host.viewers.delete(selfId);
          if (host.ws.readyState === WebSocket.OPEN) {
            host.ws.send(JSON.stringify({ type: "viewer_left", viewerId: selfId }));
          }
        }
      }
      viewers.delete(selfId);
      broadcast_host_list();
    }
  });

  ws.on("error", (err) => {
    console.error(`[WS-fel] ${err.message}`);
  });
});

// ─── STARTA ─────────────────────────────────────────────────────────────────
httpServer.listen(PORT, () => {
  console.log(`\n🚀 RemoteDesk Relay Server startad på port ${PORT}`);
  console.log(`   Hälsocheck: http://localhost:${PORT}/health\n`);
});
