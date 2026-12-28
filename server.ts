// server.ts — Bun/TS Gateway Adapter for Kilo AI Gateway + Hop/Tracert Telemetry + Multi-Page Frontend
// Run: bun run server.ts
// Optional env: KILO_API_KEY, KILO_BASE_URL, PORT (default 8080), STATIC_DIR (default "."), MAX_HOPS (default 16)

const PORT = Number(process.env.PORT || 8080);
const KILO_BASE_URL = (process.env.KILO_BASE_URL || "https://ai-gateway.kilo.ai/api/v1").replace(/\/+$/, "");
const KILO_API_KEY = process.env.KILO_API_KEY || ""; // Optional for kilo-auto/free & :free models
const STATIC_DIR = process.env.STATIC_DIR || ".";
const MAX_HOPS = Number(process.env.MAX_HOPS || 16);

const HOP_HEADER = "x-route-hops";
const HOP_COUNT_HEADER = "x-hop-count";

const EXPOSED_HEADERS = [
  "X-Route-Hops",
  "X-Hop-Count",
  "Server-Timing",
  "X-Kilo-Upstream",
].join(", ");

interface RouteHop {
  stage: string;
  target: string;
  mode: "http" | "ws" | "sse" | "meta";
  ms?: number;
  status?: string;
  opaque?: boolean;
}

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
  hops?: RouteHop[];
}

const CORS_HEADERS: Record<string, string> = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Route-Hops, X-Hop-Count",
  "Access-Control-Expose-Headers": EXPOSED_HEADERS,
};

// In-memory state
let cachedModels: ModelEntry[] = [];
let lastModelsFetch = 0;
const chats = new Map<string, ChatRecord>();
const telemetrySubscribers = new Set<ServerWebSocket<WsData>>();

type WsData =
  | { kind: "monitor"; hops: RouteHop[] }
  | { kind: "chat"; scope: "default" | "allowed" | "model"; modelId: string | null; hops: RouteHop[] };

function parseIncomingHops(headers: Headers): RouteHop[] {
  const raw = headers.get(HOP_HEADER);
  if (!raw) return [];
  return raw
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean)
    .map((entry, idx) => {
      const [stage, target = "unknown"] = entry.split("=");
      return {
        stage: stage || `hop-${idx + 1}`,
        target,
        mode: "meta" as const,
      };
    });
}

function appendHop(hops: RouteHop[], hop: RouteHop): RouteHop[] {
  return [...hops, hop];
}

function extractEdgeHops(resHeaders: Headers): RouteHop[] {
  const out: RouteHop[] = [];
  const via = resHeaders.get("via");
  if (via) {
    out.push({ stage: "upstream-via", target: via, mode: "meta" });
  }
  const cfRay = resHeaders.get("cf-ray");
  if (cfRay) {
    out.push({ stage: "edge-pop", target: cfRay, mode: "meta", status: "edge" });
  }
  return out;
}

function applyHopHeaders(headers: Headers, hops: RouteHop[], totalMs?: number) {
  headers.set(HOP_HEADER, hops.map((h) => `${h.stage}=${h.target}`).join(", "));
  headers.set(HOP_COUNT_HEADER, String(hops.length));
  headers.set("X-Kilo-Upstream", new URL(KILO_BASE_URL).hostname);
  headers.set("Access-Control-Expose-Headers", EXPOSED_HEADERS);

  const parts: string[] = [];
  if (typeof totalMs === "number" && Number.isFinite(totalMs)) {
    parts.push(`adapter_total;dur=${totalMs.toFixed(1)}`);
  }
  hops.forEach((h, idx) => {
    if (typeof h.ms === "number" && Number.isFinite(h.ms)) {
      parts.push(`hop${idx + 1};dur=${h.ms.toFixed(1)};desc="${h.stage}"`);
    }
  });
  if (parts.length) {
    headers.set("Server-Timing", parts.join(", "));
  }
}

// Helper: JSON response with CORS + hop headers
function jsonResponse(
  data: unknown,
  status = 200,
  hops?: RouteHop[],
  totalMs?: number
): Response {
  const headers = new Headers({
    "Content-Type": "application/json",
    ...CORS_HEADERS,
  });
  if (hops) applyHopHeaders(headers, hops, totalMs);

  const payload =
    hops && data && typeof data === "object" && !Array.isArray(data)
      ? { ...(data as Record<string, unknown>), hop_count: hops.length, hops }
      : data;

  return new Response(JSON.stringify(payload, null, 2), { status, headers });
}

// Helper: Kilo auth headers (plus forwarded hop chain)
function kiloHeaders(hops?: RouteHop[]): Record<string, string> {
  const h: Record<string, string> = { "Content-Type": "application/json" };
  if (KILO_API_KEY) h["Authorization"] = `Bearer ${KILO_API_KEY}`;
  if (hops && hops.length) {
    h[HOP_HEADER] = hops.map((hp) => `${hp.stage}=${hp.target}`).join(", ");
    h[HOP_COUNT_HEADER] = String(hops.length);
  }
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
async function getModels(
  forceRefresh = false,
  hops: RouteHop[] = []
): Promise<{ models: ModelEntry[]; hops: RouteHop[] }> {
  const now = Date.now();
  if (!forceRefresh && cachedModels.length > 0 && now - lastModelsFetch < 5 * 60 * 1000) {
    return {
      models: cachedModels,
      hops: appendHop(hops, {
        stage: "models-cache",
        target: "in-memory",
        mode: "meta",
        status: "hit",
      }),
    };
  }

  const t0 = performance.now();
  try {
    const res = await fetch(`${KILO_BASE_URL}/models`, { headers: kiloHeaders(hops) });
    const ms = Number((performance.now() - t0).toFixed(2));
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

    if (!mapped.some((m) => m.id === "kilo-auto/free")) {
      mapped.unshift(fallbackModels()[0]);
    } else {
      mapped.sort((a, b) => (a.id === "kilo-auto/free" ? -1 : b.id === "kilo-auto/free" ? 1 : 0));
    }

    cachedModels = mapped;
    lastModelsFetch = now;

    const nextHops = appendHop(
      [...hops, ...extractEdgeHops(res.headers)],
      {
        stage: "kilo-gateway",
        target: new URL(KILO_BASE_URL).hostname,
        mode: "http",
        ms,
        status: `HTTP ${res.status}`,
      }
    );
    return { models: cachedModels, hops: nextHops };
  } catch (err) {
    const ms = Number((performance.now() - t0).toFixed(2));
    console.warn("[models] Failed to fetch from Kilo Gateway:", err);
    if (cachedModels.length === 0) cachedModels = fallbackModels();
    return {
      models: cachedModels,
      hops: appendHop(hops, {
        stage: "kilo-gateway",
        target: new URL(KILO_BASE_URL).hostname,
        mode: "http",
        ms,
        status: "fallback",
      }),
    };
  }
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
  forcedModelId: string | null,
  baseHops: RouteHop[],
  tReqStart: number
): Promise<Response> {
  const body = (await req.json().catch(() => ({}))) as {
    query?: string;
    model_id?: string | null;
    system_instruction?: string | null;
  };
  const query = (body.query || "").trim();
  if (!query) return jsonResponse({ detail: "Missing 'query' field." }, 400, baseHops);

  const { models, hops: modelHops } = await getModels(false, baseHops);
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
    hops: modelHops,
  };
  chats.set(chatId, record);
  broadcastTelemetry();

  const t0 = performance.now();
  try {
    const upstream = await fetch(`${KILO_BASE_URL}/chat/completions`, {
      method: "POST",
      headers: kiloHeaders(modelHops),
      body: JSON.stringify({
        model: modelId,
        messages: buildMessages(query, sysPrompt),
        stream: false,
      }),
    });
    const ms = Number((performance.now() - t0).toFixed(2));
    const hops = appendHop(
      [...modelHops, ...extractEdgeHops(upstream.headers)],
      {
        stage: "kilo-completions",
        target: `${new URL(KILO_BASE_URL).hostname}:${modelId}`,
        mode: "http",
        ms,
        status: `HTTP ${upstream.status}`,
      }
    );

    const data = (await upstream.json()) as any;
    if (!upstream.ok) {
      const errMsg = data?.error?.message || JSON.stringify(data);
      record.status = "error";
      record.error = errMsg;
      record.finished_at = new Date().toISOString();
      record.hops = hops;
      broadcastTelemetry();
      return jsonResponse({ detail: errMsg }, upstream.status, hops, performance.now() - tReqStart);
    }

    const finalHops = appendHop(hops, {
      stage: "kilo-provider-edge",
      target: "kilo/upstream-router",
      mode: "meta",
      status: "opaque",
      opaque: true,
    });

    const output = data?.choices?.[0]?.message?.content || "";
    record.output = output;
    record.chunks_received = 1;
    record.status = "done";
    record.finished_at = new Date().toISOString();
    record.hops = finalHops;
    broadcastTelemetry();

    return jsonResponse(
      {
        chat_id: chatId,
        model_id: modelId,
        output,
        chunks_received: 1,
      },
      200,
      finalHops,
      performance.now() - tReqStart
    );
  } catch (err: any) {
    const ms = Number((performance.now() - t0).toFixed(2));
    const hops = appendHop(modelHops, {
      stage: "kilo-completions",
      target: new URL(KILO_BASE_URL).hostname,
      mode: "http",
      ms,
      status: "error",
    });
    record.status = "error";
    record.error = err?.message || String(err);
    record.finished_at = new Date().toISOString();
    record.hops = hops;
    broadcastTelemetry();
    return jsonResponse({ detail: record.error }, 502, hops, performance.now() - tReqStart);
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
    ws.send(JSON.stringify({ event: "error", detail: "Invalid JSON payload.", hops: ws.data.hops }));
    return;
  }

  const query = (payload.query || "").trim();
  if (!query) {
    ws.send(JSON.stringify({ event: "error", detail: "Missing 'query' field.", hops: ws.data.hops }));
    return;
  }

  const { models, hops: modelHops } = await getModels(false, ws.data.hops);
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
    hops: modelHops,
  };
  chats.set(chatId, record);
  ws.send(
    JSON.stringify({
      event: "started",
      chat_id: chatId,
      model_id: modelId,
      hop_count: modelHops.length,
      hops: modelHops,
    })
  );
  broadcastTelemetry();

  const t0 = performance.now();
  try {
    const upstream = await fetch(`${KILO_BASE_URL}/chat/completions`, {
      method: "POST",
      headers: kiloHeaders(modelHops),
      body: JSON.stringify({
        model: modelId,
        messages: buildMessages(query, sysPrompt),
        stream: true,
      }),
    });
    const ttfbMs = Number((performance.now() - t0).toFixed(2));

    if (!upstream.ok || !upstream.body) {
      const errText = await upstream.text();
      const errHops = appendHop(modelHops, {
        stage: "kilo-sse",
        target: new URL(KILO_BASE_URL).hostname,
        mode: "sse",
        ms: ttfbMs,
        status: `HTTP ${upstream.status}`,
      });
      record.status = "error";
      record.error = `HTTP ${upstream.status}: ${errText}`;
      record.finished_at = new Date().toISOString();
      record.hops = errHops;
      ws.send(JSON.stringify({ event: "error", detail: record.error, hop_count: errHops.length, hops: errHops }));
      broadcastTelemetry();
      return;
    }

    const streamHops = appendHop(
      [...modelHops, ...extractEdgeHops(upstream.headers)],
      {
        stage: "kilo-sse",
        target: `${new URL(KILO_BASE_URL).hostname}:${modelId}`,
        mode: "sse",
        ms: ttfbMs,
        status: "streaming",
      }
    );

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

    const doneHops = appendHop(streamHops, {
      stage: "kilo-provider-edge",
      target: "kilo/upstream-router",
      mode: "meta",
      status: "opaque",
      opaque: true,
    });

    record.status = "done";
    record.finished_at = new Date().toISOString();
    record.hops = doneHops;
    ws.send(
      JSON.stringify({
        event: "done",
        chat_id: chatId,
        output: record.output,
        hop_count: doneHops.length,
        hops: doneHops,
      })
    );
    broadcastTelemetry();
  } catch (err: any) {
    const errHops = appendHop(modelHops, {
      stage: "kilo-sse",
      target: new URL(KILO_BASE_URL).hostname,
      mode: "sse",
      ms: Number((performance.now() - t0).toFixed(2)),
      status: "error",
    });
    record.status = "error";
    record.error = err?.message || String(err);
    record.finished_at = new Date().toISOString();
    record.hops = errHops;
    ws.send(JSON.stringify({ event: "error", detail: record.error, hop_count: errHops.length, hops: errHops }));
    broadcastTelemetry();
  }
}

// Health check helper
async function checkUpstreamHealth(hops: RouteHop[] = []) {
  const t0 = performance.now();
  const host = new URL(KILO_BASE_URL).hostname;
  try {
    const res = await fetch(`${KILO_BASE_URL}/models`, { headers: kiloHeaders(hops) });
    const latency_ms = Number((performance.now() - t0).toFixed(2));
    const nextHops = appendHop(
      [...hops, ...extractEdgeHops(res.headers)],
      {
        stage: "kilo-health",
        target: host,
        mode: "http",
        ms: latency_ms,
        status: `HTTP ${res.status}`,
      }
    );
    if (!res.ok) return { reachable: false, latency_ms, sample_model: null, hops: nextHops };
    const { models } = await getModels(false, nextHops);
    return {
      reachable: true,
      latency_ms,
      sample_model: models[0]?.id || "kilo-auto/free",
      hops: nextHops,
    };
  } catch {
    const latency_ms = Number((performance.now() - t0).toFixed(2));
    return {
      reachable: false,
      latency_ms,
      sample_model: null,
      hops: appendHop(hops, {
        stage: "kilo-health",
        target: host,
        mode: "http",
        ms: latency_ms,
        status: "unreachable",
      }),
    };
  }
}

// Start Bun Server
Bun.serve<WsData>({
  port: PORT,
  async fetch(req, server) {
    const tReqStart = performance.now();
    const url = new URL(req.url);
    const path = url.pathname;

    const incomingHops = parseIncomingHops(req.headers);
    if (incomingHops.length >= MAX_HOPS) {
      return jsonResponse(
        { detail: "Max hops exceeded (routing loop detected)", max_hops: MAX_HOPS },
        508,
        incomingHops,
        performance.now() - tReqStart
      );
    }

    const baseHops = appendHop(incomingHops, {
      stage: "kilo-adapter",
      target: `bun:${PORT}`,
      mode: "http",
      status: "entry",
    });

    if (req.method === "OPTIONS") {
      const headers = new Headers(CORS_HEADERS);
      applyHopHeaders(headers, baseHops, performance.now() - tReqStart);
      return new Response(null, { status: 204, headers });
    }

    // --- WebSocket Upgrades ---
    if (path === "/ws/current") {
      const wsHops = appendHop(baseHops, { stage: "ws-monitor", target: "/ws/current", mode: "ws" });
      if (server.upgrade(req, { data: { kind: "monitor", hops: wsHops } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }
    if (path === "/ws/chat" || path === "/ws/chat/allowed") {
      const scope = path.endsWith("/allowed") ? "allowed" : "default";
      const wsHops = appendHop(baseHops, { stage: "ws-chat", target: path, mode: "ws" });
      if (server.upgrade(req, { data: { kind: "chat", scope, modelId: null, hops: wsHops } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }
    if (path.startsWith("/ws/chat/")) {
      const modelId = decodeURIComponent(path.slice("/ws/chat/".length));
      const wsHops = appendHop(baseHops, { stage: "ws-chat", target: modelId, mode: "ws" });
      if (server.upgrade(req, { data: { kind: "chat", scope: "model", modelId, hops: wsHops } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }

    // --- Health Routes ---
    if (path === "/health/app") {
      const { models, hops } = await getModels(false, baseHops);
      const activeQueries = Array.from(chats.values()).filter((c) => c.status === "active").length;
      return jsonResponse(
        {
          status: "ok",
          models_cached: models.length,
          allowed_models: models.filter((m) => m.allowed).length,
          active_queries: activeQueries,
        },
        200,
        hops,
        performance.now() - tReqStart
      );
    }
    if (path === "/health/gemini") {
      const health = await checkUpstreamHealth(baseHops);
      return jsonResponse(health, 200, health.hops, performance.now() - tReqStart);
    }
    if (path === "/health") {
      const { models, hops: modelHops } = await getModels(false, baseHops);
      const activeQueries = Array.from(chats.values()).filter((c) => c.status === "active").length;
      const gemini = await checkUpstreamHealth(modelHops);
      return jsonResponse(
        {
          status: gemini.reachable ? "ok" : "degraded",
          app: {
            status: "ok",
            models_cached: models.length,
            allowed_models: models.filter((m) => m.allowed).length,
            active_queries: activeQueries,
          },
          gemini,
        },
        200,
        gemini.hops,
        performance.now() - tReqStart
      );
    }

    // --- Models Routes ---
    if (path === "/models/all") {
      const refresh = url.searchParams.get("refresh") === "true";
      const { models, hops } = await getModels(refresh, baseHops);
      return jsonResponse({ models, total: models.length }, 200, hops, performance.now() - tReqStart);
    }
    if (path === "/models/allowed") {
      const { models, hops } = await getModels(false, baseHops);
      const allowed = models.filter((m) => m.allowed);
      return jsonResponse(
        {
          models: allowed,
          disallowed_count: models.length - allowed.length,
        },
        200,
        hops,
        performance.now() - tReqStart
      );
    }
    if (path === "/models/text" || path === "/models/image" || path === "/models/multi") {
      const cap = path.slice("/models/".length);
      const { models, hops } = await getModels(false, baseHops);
      return jsonResponse(
        { models: models.filter((m) => m.capabilities.includes(cap)) },
        200,
        hops,
        performance.now() - tReqStart
      );
    }
    if (path.startsWith("/models/name/")) {
      const fullName = decodeURIComponent(path.slice("/models/name/".length));
      const { models, hops } = await getModels(false, baseHops);
      const found = models.find((m) => m.name === fullName || `models/${m.id}` === fullName);
      return found
        ? jsonResponse(found, 200, hops, performance.now() - tReqStart)
        : jsonResponse({ detail: "Model not found" }, 404, hops, performance.now() - tReqStart);
    }
    if (path.startsWith("/models/")) {
      const id = decodeURIComponent(path.slice("/models/".length));
      const { models, hops } = await getModels(false, baseHops);
      const found = models.find((m) => m.id === id);
      return found
        ? jsonResponse(found, 200, hops, performance.now() - tReqStart)
        : jsonResponse({ detail: "Model not found" }, 404, hops, performance.now() - tReqStart);
    }

    // --- Chat POST Routes ---
    if (req.method === "POST" && (path === "/chat" || path === "/chat/allowed")) {
      return handlePostChat(req, null, baseHops, tReqStart);
    }
    if (req.method === "POST" && path.startsWith("/chat/")) {
      const modelId = decodeURIComponent(path.slice("/chat/".length));
      return handlePostChat(req, modelId, baseHops, tReqStart);
    }

    // --- Telemetry Routes ---
    if (path === "/current") {
      const activeOnly = url.searchParams.get("active_only") !== "false";
      const list = Array.from(chats.values()).filter((c) => !activeOnly || c.status === "active");
      return jsonResponse({ count: list.length, queries: list }, 200, baseHops, performance.now() - tReqStart);
    }
    if (path.startsWith("/current/")) {
      const chatId = path.slice("/current/".length);
      const found = chats.get(chatId);
      return found
        ? jsonResponse(found, 200, found.hops || baseHops, performance.now() - tReqStart)
        : jsonResponse({ detail: "chat_id not found" }, 404, baseHops, performance.now() - tReqStart);
    }

    // --- Static File Serving (serves your HTML/CSS/JS automatically) ---
    const targetFile = path === "/" ? "/prime.html" : path;
    const file = Bun.file(`${STATIC_DIR}${targetFile}`);
    if (await file.exists()) {
      const headers = new Headers(CORS_HEADERS);
      applyHopHeaders(headers, baseHops, performance.now() - tReqStart);
      return new Response(file, { headers });
    }

    return jsonResponse({ detail: `Not found: ${path}` }, 404, baseHops, performance.now() - tReqStart);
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
console.log(`   Upstream: ${KILO_BASE_URL} | API key: ${KILO_API_KEY ? "set" : "none (free models only)"}`);[cite: 2]
