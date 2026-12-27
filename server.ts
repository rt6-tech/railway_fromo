// server.ts — Bun/TS Gateway Adapter for Kilo AI Gateway + Your Multi-Page Frontend
// Run: bun run server.ts
// Optional env: KILO_API_KEY, KILO_BASE_URL, PORT (default 8080), STATIC_DIR (default ".")

const PORT = Number(process.env.PORT || 8080);
const KILO_BASE_URL = (process.env.KILO_BASE_URL || "https://ai-gateway.kilo.ai/api/v1").replace(/\/+$/, "");
const KILO_API_KEY = process.env.KILO_API_KEY || ""; // Optional for kilo-auto/free & :free models
const STATIC_DIR = process.env.STATIC_DIR || ".";

interface ModelEntry {
  id: string;
  name: string;
  display_name: string;
  allowed: boolean;
  capabilities: string[];
  raw?: Record<string, unknown>;
}

interface ChatRecord {
  chat_id: string;
  model_id: string;
  query: string;
  system_instruction: string | null;
  status: "active" | "done" | "error";
  output: string;
  chunks_received: number;
  started_at: string;
  finished_at?: string;
  error?: string;
}

const CORS_HEADERS: Record<string, string> = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Authorization",
};

// In-memory state
let cachedModels: ModelEntry[] = [];
let lastModelsFetch = 0;
const chats = new Map<string, ChatRecord>();
const telemetrySubscribers = new Set<ServerWebSocket<WsData>>();

type WsData =
  | { kind: "monitor" }
  | { kind: "chat"; scope: "default" | "allowed" | "model"; modelId: string | null };

// Helper: JSON response with CORS
function jsonResponse(data: unknown, status = 200): Response {
  return new Response(JSON.stringify(data, null, 2), {
    status,
    headers: { "Content-Type": "application/json", ...CORS_HEADERS },
  });
}

// Helper: Kilo auth headers
function kiloHeaders(): Record<string, string> {
  const h: Record<string, string> = { "Content-Type": "application/json" };
  if (KILO_API_KEY) h["Authorization"] = `Bearer ${KILO_API_KEY}`;
  return h;
}

// Fallback free models if upstream /models fails or requires a key
function fallbackModels(): ModelEntry[] {
  return [
    {
      id: "kilo-auto/free",
      name: "models/kilo-auto/free",
      display_name: "Kilo Auto Free (Best $0 Model)",
      allowed: true,
      capabilities: ["text"],
    },
  ];
}

// Fetch & normalize models from Kilo AI Gateway
async function getModels(forceRefresh = false): Promise<ModelEntry[]> {
  const now = Date.now();
  if (!forceRefresh && cachedModels.length > 0 && now - lastModelsFetch < 5 * 60 * 1000) {
    return cachedModels;
  }

  try {
    const res = await fetch(`${KILO_BASE_URL}/models`, { headers: kiloHeaders() });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = (await res.json()) as { data?: Array<Record<string, unknown>> };
    const rawList = Array.isArray(data.data) ? data.data : [];

    const mapped: ModelEntry[] = rawList.map((m) => {
      const id = String(m.id || "");
      const pricing = m.pricing as Record<string, string> | undefined;
      const isFree =
        id === "kilo-auto/free" ||
        id.endsWith(":free") ||
        (pricing?.prompt === "0" && pricing?.completion === "0");

      // Without an API key, only allow free models so requests succeed
      const allowed = KILO_API_KEY ? true : isFree;
      const caps: string[] = ["text"];
      if (id.includes("vision") || id.includes("-vl") || id.includes("vl-")) {
        caps.push("image", "multi");
      }

      return {
        id,
        name: `models/${id}`,
        display_name: String(m.name || id),
        allowed,
        capabilities: caps,
        raw: m,
      };
    });

    // Always keep kilo-auto/free at the top
    if (!mapped.some((m) => m.id === "kilo-auto/free")) {
      mapped.unshift(fallbackModels()[0]);
    } else {
      mapped.sort((a, b) => (a.id === "kilo-auto/free" ? -1 : b.id === "kilo-auto/free" ? 1 : 0));
    }

    cachedModels = mapped;
    lastModelsFetch = now;
  } catch (err) {
    console.warn("[models] Failed to fetch from Kilo Gateway:", err);
    if (cachedModels.length === 0) cachedModels = fallbackModels();
  }

  return cachedModels;
}

// Broadcast live telemetry to /ws/current listeners
function broadcastTelemetry() {
  if (telemetrySubscribers.size === 0) return;
  const active = Array.from(chats.values()).filter((c) => c.status === "active");
  const payload = JSON.stringify({
    timestamp: new Date().toISOString(),
    active_count: active.length,
    total_tracked: chats.size,
    queries: active,
  });
  for (const ws of telemetrySubscribers) {
    try {
      ws.send(payload);
    } catch {
      telemetrySubscribers.delete(ws);
    }
  }
}

function resolveModel(requestedId: string | null | undefined, models: ModelEntry[]): string {
  if (requestedId && requestedId.trim()) return requestedId.trim();
  const autoFree = models.find((m) => m.id === "kilo-auto/free" && m.allowed);
  if (autoFree) return autoFree.id;
  const firstAllowed = models.find((m) => m.allowed);
  return firstAllowed ? firstAllowed.id : "kilo-auto/free";
}

function buildMessages(query: string, systemInstruction: string | null) {
  const messages: Array<{ role: string; content: string }> = [];
  if (systemInstruction && systemInstruction.trim()) {
    messages.push({ role: "system", content: systemInstruction.trim() });
  }
  messages.push({ role: "user", content: query });
  return messages;
}

// Non-streaming POST chat handler
async function handlePostChat(
  req: Request,
  forcedModelId: string | null = null
): Promise<Response> {
  const body = (await req.json().catch(() => ({}))) as {
    query?: string;
    model_id?: string | null;
    system_instruction?: string | null;
  };
  const query = (body.query || "").trim();
  if (!query) return jsonResponse({ detail: "Missing 'query' field." }, 400);

  const models = await getModels();
  const modelId = resolveModel(forcedModelId || body.model_id, models);
  const sysPrompt = body.system_instruction || null;
  const chatId = crypto.randomUUID();

  const record: ChatRecord = {
    chat_id: chatId,
    model_id: modelId,
    query,
    system_instruction: sysPrompt,
    status: "active",
    output: "",
    chunks_received: 0,
    started_at: new Date().toISOString(),
  };
  chats.set(chatId, record);
  broadcastTelemetry();

  try {
    const upstream = await fetch(`${KILO_BASE_URL}/chat/completions`, {
      method: "POST",
      headers: kiloHeaders(),
      body: JSON.stringify({
        model: modelId,
        messages: buildMessages(query, sysPrompt),
        stream: false,
      }),
    });

    const data = (await upstream.json()) as any;
    if (!upstream.ok) {
      const errMsg = data?.error?.message || JSON.stringify(data);
      record.status = "error";
      record.error = errMsg;
      record.finished_at = new Date().toISOString();
      broadcastTelemetry();
      return jsonResponse({ detail: errMsg }, upstream.status);
    }

    const output = data?.choices?.[0]?.message?.content || "";
    record.output = output;
    record.chunks_received = 1;
    record.status = "done";
    record.finished_at = new Date().toISOString();
    broadcastTelemetry();

    return jsonResponse({
      chat_id: chatId,
      model_id: modelId,
      output,
      chunks_received: 1,
    });
  } catch (err: any) {
    record.status = "error";
    record.error = err?.message || String(err);
    record.finished_at = new Date().toISOString();
    broadcastTelemetry();
    return jsonResponse({ detail: record.error }, 502);
  }
}

// Streaming WebSocket chat handler (parses SSE from Kilo Gateway)
async function handleWsChat(
  ws: ServerWebSocket<WsData>,
  rawMessage: string | Buffer,
  forcedModelId: string | null = null
) {
  let payload: { query?: string; model_id?: string | null; system_instruction?: string | null };
  try {
    payload = JSON.parse(rawMessage.toString());
  } catch {
    ws.send(JSON.stringify({ event: "error", detail: "Invalid JSON payload." }));
    return;
  }

  const query = (payload.query || "").trim();
  if (!query) {
    ws.send(JSON.stringify({ event: "error", detail: "Missing 'query' field." }));
    return;
  }

  const models = await getModels();
  const modelId = resolveModel(forcedModelId || payload.model_id, models);
  const sysPrompt = payload.system_instruction || null;
  const chatId = crypto.randomUUID();

  const record: ChatRecord = {
    chat_id: chatId,
    model_id: modelId,
    query,
    system_instruction: sysPrompt,
    status: "active",
    output: "",
    chunks_received: 0,
    started_at: new Date().toISOString(),
  };
  chats.set(chatId, record);
  ws.send(JSON.stringify({ event: "started", chat_id: chatId, model_id: modelId }));
  broadcastTelemetry();

  try {
    const upstream = await fetch(`${KILO_BASE_URL}/chat/completions`, {
      method: "POST",
      headers: kiloHeaders(),
      body: JSON.stringify({
        model: modelId,
        messages: buildMessages(query, sysPrompt),
        stream: true,
      }),
    });

    if (!upstream.ok || !upstream.body) {
      const errText = await upstream.text();
      record.status = "error";
      record.error = `HTTP ${upstream.status}: ${errText}`;
      record.finished_at = new Date().toISOString();
      ws.send(JSON.stringify({ event: "error", detail: record.error }));
      broadcastTelemetry();
      return;
    }

    const reader = upstream.body.getReader();
    const decoder = new TextDecoder();
    let sseBuffer = "";

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      sseBuffer += decoder.decode(value, { stream: true });

      const lines = sseBuffer.split("\n");
      sseBuffer = lines.pop() || "";

      for (const rawLine of lines) {
        const line = rawLine.trim();
        if (!line.startsWith("data:")) continue;
        const dataStr = line.slice(5).trim();
        if (dataStr === "[DONE]") continue;

        try {
          const parsed = JSON.parse(dataStr);
          const delta = parsed?.choices?.[0]?.delta?.content;
          if (typeof delta === "string" && delta.length > 0) {
            record.chunks_received += 1;
            record.output += delta;
            ws.send(
              JSON.stringify({
                event: "chunk",
                text: delta,
                chunk_index: record.chunks_received,
              })
            );
          }
        } catch {
          // Ignore partial SSE keepalives
        }
      }
    }

    record.status = "done";
    record.finished_at = new Date().toISOString();
    ws.send(JSON.stringify({ event: "done", chat_id: chatId, output: record.output }));
    broadcastTelemetry();
  } catch (err: any) {
    record.status = "error";
    record.error = err?.message || String(err);
    record.finished_at = new Date().toISOString();
    ws.send(JSON.stringify({ event: "error", detail: record.error }));
    broadcastTelemetry();
  }
}

// Health check helper
async function checkUpstreamHealth() {
  const t0 = performance.now();
  try {
    const res = await fetch(`${KILO_BASE_URL}/models`, { headers: kiloHeaders() });
    const latency_ms = Number((performance.now() - t0).toFixed(2));
    if (!res.ok) return { reachable: false, latency_ms, sample_model: null };
    const models = await getModels();
    return {
      reachable: true,
      latency_ms,
      sample_model: models[0]?.id || "kilo-auto/free",
    };
  } catch {
    return {
      reachable: false,
      latency_ms: Number((performance.now() - t0).toFixed(2)),
      sample_model: null,
    };
  }
}

// Start Bun Server
Bun.serve<WsData>({
  port: PORT,
  async fetch(req, server) {
    const url = new URL(req.url);
    const path = url.pathname;

    if (req.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS_HEADERS });
    }

    // --- WebSocket Upgrades ---
    if (path === "/ws/current") {
      if (server.upgrade(req, { data: { kind: "monitor" } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }
    if (path === "/ws/chat" || path === "/ws/chat/allowed") {
      const scope = path.endsWith("/allowed") ? "allowed" : "default";
      if (server.upgrade(req, { data: { kind: "chat", scope, modelId: null } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }
    if (path.startsWith("/ws/chat/")) {
      const modelId = decodeURIComponent(path.slice("/ws/chat/".length));
      if (server.upgrade(req, { data: { kind: "chat", scope: "model", modelId } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }

    // --- Health Routes ---
    if (path === "/health/app") {
      const models = await getModels();
      const activeQueries = Array.from(chats.values()).filter((c) => c.status === "active").length;
      return jsonResponse({
        status: "ok",
        models_cached: models.length,
        allowed_models: models.filter((m) => m.allowed).length,
        active_queries: activeQueries,
      });
    }
    if (path === "/health/gemini") {
      return jsonResponse(await checkUpstreamHealth());
    }
    if (path === "/health") {
      const models = await getModels();
      const activeQueries = Array.from(chats.values()).filter((c) => c.status === "active").length;
      const gemini = await checkUpstreamHealth();
      return jsonResponse({
        status: gemini.reachable ? "ok" : "degraded",
        app: {
          status: "ok",
          models_cached: models.length,
          allowed_models: models.filter((m) => m.allowed).length,
          active_queries: activeQueries,
        },
        gemini,
      });
    }

    // --- Models Routes ---
    if (path === "/models/all") {
      const refresh = url.searchParams.get("refresh") === "true";
      const models = await getModels(refresh);
      return jsonResponse({ models, total: models.length });
    }
    if (path === "/models/allowed") {
      const models = await getModels();
      const allowed = models.filter((m) => m.allowed);
      return jsonResponse({
        models: allowed,
        disallowed_count: models.length - allowed.length,
      });
    }
    if (path === "/models/text" || path === "/models/image" || path === "/models/multi") {
      const cap = path.slice("/models/".length);
      const models = await getModels();
      return jsonResponse({
        models: models.filter((m) => m.capabilities.includes(cap)),
      });
    }
    if (path.startsWith("/models/name/")) {
      const fullName = decodeURIComponent(path.slice("/models/name/".length));
      const models = await getModels();
      const found = models.find((m) => m.name === fullName || `models/${m.id}` === fullName);
      return found ? jsonResponse(found) : jsonResponse({ detail: "Model not found" }, 404);
    }
    if (path.startsWith("/models/")) {
      const id = decodeURIComponent(path.slice("/models/".length));
      const models = await getModels();
      const found = models.find((m) => m.id === id);
      return found ? jsonResponse(found) : jsonResponse({ detail: "Model not found" }, 404);
    }

    // --- Chat POST Routes ---
    if (req.method === "POST" && (path === "/chat" || path === "/chat/allowed")) {
      return handlePostChat(req, null);
    }
    if (req.method === "POST" && path.startsWith("/chat/")) {
      const modelId = decodeURIComponent(path.slice("/chat/".length));
      return handlePostChat(req, modelId);
    }

    // --- Telemetry Routes ---
    if (path === "/current") {
      const activeOnly = url.searchParams.get("active_only") !== "false";
      const list = Array.from(chats.values()).filter((c) => !activeOnly || c.status === "active");
      return jsonResponse({ count: list.length, queries: list });
    }
    if (path.startsWith("/current/")) {
      const chatId = path.slice("/current/".length);
      const found = chats.get(chatId);
      return found ? jsonResponse(found) : jsonResponse({ detail: "chat_id not found" }, 404);
    }

    // --- Static File Serving (serves your HTML/CSS/JS automatically) ---
    const targetFile = path === "/" ? "/prime.html" : path;
    const file = Bun.file(`${STATIC_DIR}${targetFile}`);
    if (await file.exists()) {
      return new Response(file, { headers: CORS_HEADERS });
    }

    return jsonResponse({ detail: `Not found: ${path}` }, 404);
  },

  websocket: {
    open(ws) {
      if (ws.data.kind === "monitor") {
        telemetrySubscribers.add(ws);
        broadcastTelemetry();
      }
    },
    message(ws, message) {
      if (ws.data.kind === "chat") {
        handleWsChat(ws, message, ws.data.modelId);
      }
    },
    close(ws) {
      if (ws.data.kind === "monitor") {
        telemetrySubscribers.delete(ws);
      }
    },
  },
});

console.log(`🚀 Kilo Gateway Adapter running at http://127.0.0.1:${PORT}`);
console.log(`   Upstream: ${KILO_BASE_URL} | API key: ${KILO_API_KEY ? "set" : "none (free models only)"}`);
