/**
 * node.js — Réplica do serviço de pedidos
 *
 * Cada instância representa um nó (PRIMARY ou REPLICA) que:
 *  - Armazena pedidos em memória com checkpoints em disco
 *  - Propaga escrita para as outras réplicas (replicação síncrona)
 *  - Detecta se é primário ou réplica pelo papel recebido no startup
 *
 * Uso:
 *   NODE_ID=1 ROLE=primary PORT=3001 PEERS=3002,3003 node node.js
 *   NODE_ID=2 ROLE=replica PORT=3002 PEERS=3001,3003 node node.js
 *   NODE_ID=3 ROLE=replica PORT=3003 PEERS=3001,3002 node node.js
 */

const express = require("express");
const axios   = require("axios");
const fs      = require("fs");
const path    = require("path");

// ─── Configuração via variáveis de ambiente ───────────────────────────────────
const NODE_ID = process.env.NODE_ID || "1";
const PORT    = parseInt(process.env.PORT || "3001");
let   ROLE    = (process.env.ROLE || "replica").toLowerCase(); // "primary" | "replica"
const PEER_PORTS = (process.env.PEERS || "").split(",").filter(Boolean).map(Number);

// Endereços dos pares
const peers = PEER_PORTS.map(p => `http://localhost:${p}`);

// ─── Estado do nó ─────────────────────────────────────────────────────────────
let alive   = true;                  // false → simula falha do nó
let orders  = {};                    // { [orderId]: Order }
let version = 0;                     // contador de versão (para detect. divergência)

const CHECKPOINT_FILE = path.join(__dirname, `checkpoint_node${NODE_ID}.json`);

// ─── Utilidades ───────────────────────────────────────────────────────────────
function log(msg) {
  const ts = new Date().toISOString().substring(11, 23);
  console.log(`[${ts}] [Node ${NODE_ID}/${ROLE.toUpperCase()}] ${msg}`);
}

function saveCheckpoint() {
  fs.writeFileSync(CHECKPOINT_FILE, JSON.stringify({ version, orders }, null, 2));
}

function loadCheckpoint() {
  if (fs.existsSync(CHECKPOINT_FILE)) {
    try {
      const data = JSON.parse(fs.readFileSync(CHECKPOINT_FILE, "utf8"));
      version = data.version || 0;
      orders  = data.orders  || {};
      log(`Checkpoint carregado — versão ${version}, ${Object.keys(orders).length} pedido(s).`);
    } catch (e) {
      log("Checkpoint corrompido, iniciando do zero.");
    }
  }
}

// ─── Replicação síncrona ───────────────────────────────────────────────────────
async function replicateToPeers(order) {
  const results = await Promise.allSettled(
    peers.map(peer =>
      axios.post(`${peer}/internal/replicate`, { order, version }, { timeout: 1500 })
    )
  );

  let ok = 0;
  results.forEach((r, i) => {
    if (r.status === "fulfilled") { ok++; }
    else { log(`Réplica ${PEER_PORTS[i]} inacessível: ${r.reason?.message}`); }
  });

  const quorum = Math.floor((peers.length + 1) / 2) + 1; // maioria
  log(`Replicação: ${ok}/${peers.length} pares confirmados (quórum necessário: ${quorum - 1} pares).`);
  return ok >= quorum - 1; // ok inclui o primário implicitamente
}

// ─── Eleição simples de líder (bully simplificado) ────────────────────────────
async function electLeader() {
  // Cada nó pergunta se há alguém "mais antigo" (PORT menor) vivo.
  // O menor PORT disponível assume o papel de primário.
  const allPorts   = [PORT, ...PEER_PORTS].sort((a, b) => a - b);
  const smallerPeers = peers.filter((_, i) => PEER_PORTS[i] < PORT);

  for (const peer of smallerPeers) {
    try {
      const res = await axios.get(`${peer}/health`, { timeout: 800 });
      if (res.data.alive) return; // Existe alguém com prioridade maior — não sou líder
    } catch (_) {}
  }

  // Ninguém com porta menor respondeu → este nó é o primário
  if (ROLE !== "primary") {
    ROLE = "primary";
    log("Eleição concluída — ESTE NÓ É O NOVO PRIMÁRIO.");
    // Notifica demais réplicas
    await Promise.allSettled(
      peers.map(p => axios.post(`${p}/internal/set-role`, { newPrimary: PORT }, { timeout: 800 }))
    );
  }
}

// ─── HTTP Server ──────────────────────────────────────────────────────────────
const app = express();
app.use(express.json());

// Middleware: rejeita se nó estiver morto
app.use((req, res, next) => {
  if (!alive && !req.path.startsWith("/admin")) {
    return res.status(503).json({ error: "Nó indisponível (falha simulada)" });
  }
  next();
});

// GET /health
app.get("/health", (req, res) => {
  res.json({ nodeId: NODE_ID, role: ROLE, alive, version, orderCount: Object.keys(orders).length });
});

// POST /orders — cria pedido (apenas primário aceita escritas externas)
app.post("/orders", async (req, res) => {
  if (ROLE !== "primary") {
    // Redireciona para o primário (o cliente deve retentar)
    return res.status(307).json({ error: "Não sou o primário. Redirecione a requisição.", role: ROLE });
  }

  const { productId, quantity, customerId } = req.body;
  if (!productId || !quantity || !customerId) {
    return res.status(400).json({ error: "productId, quantity e customerId são obrigatórios." });
  }

  const orderId = `ORD-${Date.now()}-${Math.random().toString(36).slice(2, 6).toUpperCase()}`;
  const order = {
    orderId,
    productId,
    quantity,
    customerId,
    status: "CONFIRMED",
    createdAt: new Date().toISOString(),
    node: NODE_ID,
  };

  // 1. Persiste localmente
  version++;
  orders[orderId] = order;
  saveCheckpoint();

  // 2. Replica para os pares
  const replicated = await replicateToPeers(order);
  log(`Pedido ${orderId} criado. Replicação bem-sucedida: ${replicated}`);

  res.status(201).json({ ...order, replicated });
});

// GET /orders — lista pedidos
app.get("/orders", (req, res) => {
  res.json({ nodeId: NODE_ID, role: ROLE, version, orders: Object.values(orders) });
});

// GET /orders/:id
app.get("/orders/:id", (req, res) => {
  const order = orders[req.params.id];
  if (!order) return res.status(404).json({ error: "Pedido não encontrado." });
  res.json(order);
});

// ─── Rota interna: recebe réplica ─────────────────────────────────────────────
app.post("/internal/replicate", (req, res) => {
  const { order, version: primaryVersion } = req.body;
  if (!order) return res.status(400).json({ error: "order ausente." });

  orders[order.orderId] = order;
  if (primaryVersion > version) version = primaryVersion;
  saveCheckpoint();

  log(`Réplica recebida: ${order.orderId} (versão primária: ${primaryVersion})`);
  res.json({ ok: true, version });
});

// ─── Rota interna: atualiza papel após eleição ────────────────────────────────
app.post("/internal/set-role", (req, res) => {
  const { newPrimary } = req.body;
  if (newPrimary !== PORT) {
    ROLE = "replica";
    log(`Papel atualizado para REPLICA (novo primário na porta ${newPrimary}).`);
  }
  res.json({ ok: true, role: ROLE });
});

// ─── Rotas de administração (sobrevivem à falha simulada) ─────────────────────

// POST /admin/kill — simula falha do nó
app.post("/admin/kill", (req, res) => {
  alive = false;
  log("FALHA SIMULADA — nó fora do ar.");
  res.json({ ok: true, message: `Nó ${NODE_ID} morto.` });
});

// POST /admin/recover — recupera nó e recarrega checkpoint
app.post("/admin/recover", async (req, res) => {
  loadCheckpoint();
  alive = true;
  log("RECUPERADO — nó voltou ao ar.");

  // Tenta assumir papel correto após recovery
  await electLeader();
  res.json({ ok: true, message: `Nó ${NODE_ID} recuperado.`, role: ROLE, version });
});

// POST /admin/sync — força sincronização com um par
app.post("/admin/sync", async (req, res) => {
  let synced = false;
  for (const peer of peers) {
    try {
      const r = await axios.get(`${peer}/orders`, { timeout: 2000 });
      if (r.data.version > version) {
        orders  = Object.fromEntries(r.data.orders.map(o => [o.orderId, o]));
        version = r.data.version;
        saveCheckpoint();
        log(`Sincronizado com ${peer} — versão atualizada para ${version}.`);
        synced = true;
        break;
      }
    } catch (_) {}
  }
  res.json({ ok: synced, version, orderCount: Object.keys(orders).length });
});

// ─── Inicialização ────────────────────────────────────────────────────────────
loadCheckpoint();
app.listen(PORT, () => {
  log(`Iniciado na porta ${PORT}`);
  // Atrasa a eleição para dar tempo aos demais nós subirem
  setTimeout(electLeader, 3000);
});