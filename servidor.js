import http from "node:http";
import { randomUUID } from "node:crypto";
import { WebSocketServer, createWebSocketStream } from "ws";

const CHAVE = process.env.CHAVE;
if (!CHAVE || CHAVE.length < 12) throw new Error("Defina CHAVE com pelo menos 12 caracteres");
const PORTA = process.env.PORT || 8080;
let pc = null;                       // conexão de controle do PC do mestre
const espera = new Map();            // id -> callback aguardando um canal
const wss = new WebSocketServer({ noServer: true });

function canal(cb) {
  if (!pc) return cb(new Error("Mesa fechada"));
  const id = randomUUID();
  const t = setTimeout(() => { espera.delete(id); cb(new Error("O PC não respondeu")); }, 10000);
  espera.set(id, (s) => { clearTimeout(t); cb(null, s); });
  pc.send(id);
}

// Faz um WebSocket se comportar como o socket que o http espera
function comoSocket(ws) {
  const s = createWebSocketStream(ws);
  for (const f of ["setKeepAlive", "setNoDelay", "setTimeout", "ref", "unref"]) s[f] = () => s;
  s.on("error", () => ws.terminate());
  return s;
}

class Agente extends http.Agent { createConnection(_o, cb) { canal(cb); } }
const agente = new Agente({ keepAlive: true, maxSockets: 24 });

const servidor = http.createServer((req, res) => {
  const headers = { ...req.headers, "x-forwarded-proto": req.headers["x-forwarded-proto"] || "http" };
  const ida = http.request({ agent: agente, method: req.method, path: req.url, headers }, (volta) => {
    res.writeHead(volta.statusCode, volta.headers);
    volta.pipe(res);
  });
  ida.on("error", () => {
    if (res.headersSent) return res.destroy();
    res.writeHead(502, { "content-type": "text/html; charset=utf-8" });
    res.end("<meta name=viewport content='width=device-width'><h1>A mesa está fechada</h1><p>Peça ao mestre para abrir e recarregue a página.</p>");
  });
  req.pipe(ida);
});

servidor.on("upgrade", (req, socket, head) => {
  socket.on("error", () => socket.destroy());
  const url = new URL(req.url, "http://x");
  if (url.pathname.startsWith("/__mesa/")) {
    if (req.headers["x-chave"] !== CHAVE) return socket.destroy();
    return wss.handleUpgrade(req, socket, head, (ws) => {
      ws.on("error", () => ws.terminate());
      const vivo = setInterval(() => ws.ping(), 25000);
      ws.on("close", () => clearInterval(vivo));
      if (url.pathname === "/__mesa/controle") {
        pc?.close();
        pc = ws;
        ws.on("close", () => { if (pc === ws) pc = null; });
        return;
      }
      const cb = espera.get(url.searchParams.get("id"));
      espera.delete(url.searchParams.get("id"));
      cb ? cb(comoSocket(ws)) : ws.close();
    });
  }
  // WebSocket do Foundry: repassa o pedido e liga os dois lados
  canal((erro, s) => {
    if (erro) return socket.destroy();
    let pedido = `${req.method} ${req.url} HTTP/1.1\r\n`;
    for (let i = 0; i < req.rawHeaders.length; i += 2) pedido += `${req.rawHeaders[i]}: ${req.rawHeaders[i + 1]}\r\n`;
    s.write(pedido + "\r\n");
    if (head.length) s.write(head);
    socket.pipe(s).pipe(socket);
    socket.on("close", () => s.destroy());
    s.on("close", () => socket.destroy());
  });
});

servidor.listen(PORTA, () => console.log("Retransmissor na porta " + PORTA));
