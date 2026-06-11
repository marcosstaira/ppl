/**
 * simulation.js — Orquestra os três nós e executa cenários de tolerância a falhas
 *
 * Cenários:
 *  1. Operação normal: criar pedidos e consultar
 *  2. Falha do primário → eleição automática → criação de pedido no novo primário
 *  3. Recuperação do nó falho → sincronização → consistência verificada
 */

const { spawn }  = require("child_process");
const axios      = require("axios");

// ─── Configuração dos nós ──────────────────────────────────────────────────────
const NODES = [
  { id: "1", port: 3001, role: "primary",  peers: "3002,3003" },
  { id: "2", port: 3002, role: "replica",  peers: "3001,3003" },
  { id: "3", port: 3003, role: "replica",  peers: "3001,3002" },
];

const processes = [];

// ─── Utilidades ───────────────────────────────────────────────────────────────
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const url   = (port, path) => `http://localhost:${port}${path}`;

let stepNum = 0;
function step(msg) {
  stepNum++;
  console.log(`\n${"─".repeat(70)}`);
  console.log(`  PASSO ${stepNum}: ${msg}`);
  console.log("─".repeat(70));
}

function info(msg)    { console.log(`  ℹ  ${msg}`); }
function success(msg) { console.log(`  ✅ ${msg}`); }
function warn(msg)    { console.log(`  ⚠️  ${msg}`); }
function fail(msg)    { console.log(`  ❌ ${msg}`); }

async function safeGet(port, path) {
  try { return (await axios.get(url(port, path), { timeout: 2000 })).data; }
  catch (e) { return null; }
}
async function safePost(port, path, body = {}) {
  try { return (await axios.post(url(port, path), body, { timeout: 2000 })).data; }
  catch (e) { return null; }
}

// ─── Inicia os três nós ───────────────────────────────────────────────────────
function startNodes() {
  NODES.forEach(n => {
    const env = {
      ...process.env,
      NODE_ID: n.id,
      PORT:    String(n.port),
      ROLE:    n.role,
      PEERS:   n.peers,
    };
    const proc = spawn("node", ["node.js"], { env, cwd: __dirname });
    proc.stdout.on("data", d => process.stdout.write(`[Node${n.id}] ${d}`));
    proc.stderr.on("data", d => process.stderr.write(`[Node${n.id}] ${d}`));
    processes.push(proc);
  });
}

function killAll() {
  processes.forEach(p => p.kill());
}

// ─── Helpers de consulta ──────────────────────────────────────────────────────
async function printClusterStatus() {
  console.log("\n  === Status do Cluster ===");
  for (const n of NODES) {
    const h = await safeGet(n.port, "/health");
    if (h) {
      console.log(`  Node ${h.nodeId} [porta ${n.port}] | papel=${h.role.toUpperCase()} | alive=${h.alive} | versão=${h.version} | pedidos=${h.orderCount}`);
    } else {
      console.log(`  Node ${n.id} [porta ${n.port}] | INACESSÍVEL`);
    }
  }
}

async function checkConsistency() {
  const snapshots = [];
  for (const n of NODES) {
    const data = await safeGet(n.port, "/orders");
    if (data) snapshots.push({ nodeId: n.id, version: data.version, count: data.orders.length, ids: data.orders.map(o => o.orderId).sort() });
  }

  const allSameCount = snapshots.every(s => s.count === snapshots[0].count);
  const allSameIds   = snapshots.every(s => JSON.stringify(s.ids) === JSON.stringify(snapshots[0].ids));

  if (allSameCount && allSameIds) {
    success(`Consistência verificada: todos os ${snapshots.length} nós têm ${snapshots[0].count} pedido(s) idênticos.`);
  } else {
    warn("Divergência detectada entre réplicas:");
    snapshots.forEach(s => console.log(`    Node ${s.nodeId}: ${s.count} pedido(s), versão ${s.version}`));
  }
  return { allSameCount, allSameIds, snapshots };
}

// ─── Cria um pedido no primário atual ─────────────────────────────────────────
async function createOrder(port, payload) {
  try {
    const res = await axios.post(url(port, "/orders"), payload, { timeout: 3000 });
    return res.data;
  } catch (e) {
    return e.response?.data || null;
  }
}

// ─── Cenários ────────────────────────────────────────────────────────────────
async function run() {
  console.log("\n" + "═".repeat(70));
  console.log("  SIMULAÇÃO: TOLERÂNCIA A FALHAS — E-COMMERCE DISTRIBUÍDO");
  console.log("  (Black Friday Edition)");
  console.log("═".repeat(70));

  startNodes();

  step("Aguardando inicialização dos nós...");
  await sleep(4000);
  await printClusterStatus();

  // ── Cenário 1: Operação Normal ─────────────────────────────────────────────
  step("CENÁRIO 1 — Operação Normal: criação de pedidos durante alta demanda");

  const orders1 = [
    { productId: "NOTEBOOK-PRO", quantity: 1, customerId: "cliente_001" },
    { productId: "SMARTPHONE-X", quantity: 2, customerId: "cliente_002" },
    { productId: "HEADSET-GAMER",quantity: 1, customerId: "cliente_003" },
  ];

  for (const payload of orders1) {
    const r = await createOrder(3001, payload);
    if (r?.orderId) success(`Pedido criado: ${r.orderId} | replicado=${r.replicated}`);
    else            fail(`Falha ao criar pedido para ${payload.productId}`);
    await sleep(300);
  }

  await sleep(500);
  await checkConsistency();

  // ── Cenário 2: Falha do Primário ───────────────────────────────────────────
  step("CENÁRIO 2 — Falha do Primário (Node 1 cai)");
  warn("Simulando queda do Node 1 (primário)...");
  await safePost(3001, "/admin/kill");
  await sleep(1000);
  await printClusterStatus();

  step("Tentativa de pedido no primário morto → deve falhar");
  const failedOrder = await createOrder(3001, { productId: "TV-4K", quantity: 1, customerId: "cliente_004" });
  if (!failedOrder || failedOrder.error) fail(`Rejeitado corretamente: ${failedOrder?.error || "sem resposta"}`);

  step("Aguardando eleição de novo líder...");
  await sleep(5500);
  await printClusterStatus();

  // Descobre quem é o novo primário
  let newPrimaryPort = null;
  for (const n of [3002, 3003]) {
    const h = await safeGet(n, "/health");
    if (h?.role === "primary") { newPrimaryPort = n; break; }
  }

  if (newPrimaryPort) {
    success(`Novo primário eleito na porta ${newPrimaryPort}!`);
    step("Criando pedido no novo primário");
    const r = await createOrder(newPrimaryPort, { productId: "TV-4K", quantity: 1, customerId: "cliente_004" });
    if (r?.orderId) success(`Pedido criado com sucesso: ${r.orderId}`);
    else            warn(`Resposta inesperada: ${JSON.stringify(r)}`);
  } else {
    warn("Nenhum primário encontrado ainda. O cluster ainda pode estar em eleição.");
  }

  // ── Cenário 3: Recuperação do Nó ──────────────────────────────────────────
  step("CENÁRIO 3 — Recuperação do Node 1 com sincronização");
  info("Recuperando Node 1...");
  const recovery = await safePost(3001, "/admin/recover");
  if (recovery?.ok) success(`Node 1 recuperado. Papel: ${recovery.role}`);

  await sleep(1000);
  info("Sincronizando estado (catch-up com o cluster)...");
  const sync = await safePost(3001, "/admin/sync");
  if (sync?.ok) success(`Sincronizado com sucesso! Versão: ${sync.version}, Pedidos: ${sync.orderCount}`);
  else          warn("Sincronização não foi necessária ou falhou.");

  await sleep(500);

  // ── Verificação final de consistência ─────────────────────────────────────
  step("Verificação Final: consistência de dados em todos os nós");
  await printClusterStatus();
  const { allSameCount, allSameIds } = await checkConsistency();

  console.log("\n" + "═".repeat(70));
  console.log("  RESULTADO FINAL");
  console.log("═".repeat(70));
  if (allSameCount && allSameIds) {
    success("SISTEMA CONSISTENTE: todos os nós possuem os mesmos pedidos.");
    success("Tolerância a falhas validada com sucesso.");
  } else {
    warn("Inconsistência detectada — verifique os logs acima.");
  }
  console.log("═".repeat(70) + "\n");

  killAll();
  process.exit(0);
}

run().catch(e => { console.error(e); killAll(); process.exit(1); });