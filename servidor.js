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
  const t = setTimeout(() => { espera.delete(id); cb(new Error("O PC não respondeu")); }, 60000);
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


// ---- app dos jogadores (instalável no celular e no PC) ----
const PAGINA = `<!doctype html><html lang=pt-BR><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Mesa</title>
<link rel=manifest href=/__mesa/manifest.webmanifest><link rel=apple-touch-icon href=/__mesa/192.png><meta name=theme-color content="#14121a">
<style>body{font-family:sans-serif;background:#14121a;color:#eee;text-align:center;padding:60px 20px}button{font-size:20px;padding:14px 32px;margin:8px;border:0;border-radius:8px;background:#ff8a3d}button:disabled{opacity:.4}</style>
<h1>Campanhas Real</h1><p id=e>Procurando a mesa...</p><button id=b disabled>Entrar na mesa</button><br><button id=i hidden>Instalar app</button>
<p><small>iPhone: Compartilhar → Adicionar à Tela de Início</small></p>
<script>b.onclick=()=>location.href='/join';addEventListener('beforeinstallprompt',ev=>{ev.preventDefault();i.hidden=false;i.onclick=()=>ev.prompt()});
async function f(){try{const d=await(await fetch('/__mesa/status',{cache:'no-store'})).json();b.disabled=!d.aberta;e.textContent=d.aberta?'A mesa está aberta!':'Esperando o mestre abrir a mesa...'}catch{e.textContent='Sem conexão.'}}f();setInterval(f,5000)</script>`;
const icone = (n) => ({ src: `/__mesa/${n}.png`, sizes: `${n}x${n}`, type: "image/png" });
const ARQUIVOS = {
  app: ["text/html; charset=utf-8", PAGINA],
  "manifest.webmanifest": ["application/manifest+json", JSON.stringify({ name: "Mesa Campanhas Real", short_name: "Mesa", start_url: "/__mesa/app", scope: "/", display: "standalone", background_color: "#14121a", theme_color: "#14121a", icons: [icone(192), icone(512)] })],
  "192.png": ["image/png", Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAIAAADdvvtQAAADvElEQVR4nO3czW0cOxCFUeqFYNgbb5WkQnCSjkBJvEUB44E08ti6klkkz0mA3Y1vqn8G4MPXL98HvNd/sw+AtQmIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgI6I7np8fZh9Dag+1d3vIinW8/fs46ks5MoNteDx6j6CYT6KW7oRhF1wT0y1/NGBkVAY3x3tuThoaARvxwc3hGRwf0gc/Fx2Z0aECf9Ep1YEbHBfTZb+OnNXRWQP/sW845GZ0S0JTPgCdktH9Ac78gb9/Q5gE1+f9h44y2DahJOte2zGjDgBqmc7FfQ1sF1DmdaztltE9Aq9RzsUdGOwS0XDrXVs9o7YCWTudi6YZWDWiPdK4tmtGSAe1Xz8VyGS0W0MbpXKzV0DIBnZDOtVUyWiOg0+q56J9R94COTeeieUN9A5LOtbYZdQxIOm9pmFG7gNRzV6uMGgUknT/Xp6EWAUnnfTpkNDkg6eTmZjRzdw71fIi5l3HOBJLOZ5gyiuwPRERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBEREQEQERERARAREREBEBETk4euX77PWfn56nLX0Zr79+Dlr6ZkTaOJp72TuZZw5gS6Movfp8AtsEVCR0Z/rkE5pFFCR0V196hkNAxoaelurdErHgIqMrjVMp/QNqMiobTqle0Dl2Iya1zNWCWic11D/dMoyAZUTMlolnbJYQGXjjNaqZywa0NixoeXSKasGVPbIaNF0ytoBlaUzWrqesUdAZbmMVk+n7BPQWKehPdIpWwVUOme0Uzplw4BKw4z2q2dsHFBpktGW6ZTNAxqzG9o4nbJ/QGVKRtvXM84JqPyzjE5Ip5wV0Pj8hs5JpxwXUPmkjE6rZxwbUPnAjA5MpxwdUAkzOjadIqAx3tvQ4ekUAf3yVxmppwjopbsZSeeagG67mZF0XrM/0G2vW1HPTSbQHc9Pj9L5DQERcQsjIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIiIgIgIiIiAiAiIiICICIvI/xVjYxzuAYkwAAAAASUVORK5CYII=", "base64")],
  "512.png": ["image/png", Buffer.from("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", "base64")],
};
// mídia fica guardada no aparelho por 1 dia: carrega mais rápido e gasta menos banda
const MIDIA = /\.(png|jpe?g|webp|gif|svg|mp3|ogg|wav|webm|mp4|woff2?)(\?|$)/i;

const servidor = http.createServer((req, res) => {
  if (req.url.startsWith("/__mesa/")) {
    const nome = req.url.split("?")[0].slice("/__mesa/".length);
    if (nome === "status") return res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" }).end(JSON.stringify({ aberta: !!pc }));
    const a = Object.hasOwn(ARQUIVOS, nome) && ARQUIVOS[nome];
    return a ? res.writeHead(200, { "content-type": a[0] }).end(a[1]) : res.writeHead(404).end();
  }
  if (!pc) return res.writeHead(302, { location: "/__mesa/app" }).end();
  const headers = { ...req.headers, "x-forwarded-proto": req.headers["x-forwarded-proto"] || "http" };
  const ida = http.request({ agent: agente, method: req.method, path: req.url, headers }, (volta) => {
    if (volta.statusCode === 200 && MIDIA.test(req.url)) volta.headers["cache-control"] = "public, max-age=86400";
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
