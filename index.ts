/**
 * Codex LB Provider Extension
 *
 * Registers codex-lb (http://localhost:2455) as a custom provider with
 * higher compatibility than the default models.json entry:
 *
 *   - Stale-While-Revalidate model sync: live `/v1/models` (Codex catalog
 *     when `client_version` is present, OpenAI-compatible otherwise) is
 *     merged with the embedded catalog and hot-swapped at runtime, so new
 *     upstream models (gpt-5.6-*) appear without editing models.json.
 *   - patch.json + custom-models.json overlays applied on top of the winner.
 *   - Usage footer: fetches account/request limits from the dashboard API
 *     and renders a status-line footer while codex-lb models are active.
 *   - Orphaned tool-call repair: synthesizes placeholder tool results for
 *     assistant tool calls whose matching `tool` result was dropped during
 *     context compaction (prevents 400s on Responses-style requests).
 *
 * Usage:
 *   # Option 1: env var (existing codex-lb setup)
 *   export CODEX_LB_API_KEY=your-api-key
 *
 *   # Option 2: store in auth.json (recommended for /login support)
 *   # Add to ~/.pi/agent/auth.json:
 *   #   "codex-lb": { "type": "api_key", "key": "your-api-key" }
 *
 *   pi -e ~/.pi/agent/extensions/pi-codex-lb-provider
 *   # or place in ~/.pi/agent/extensions/ for auto-discovery
 *
 * @see https://github.com/Soju06/codex-lb
 */

import type { ExtensionAPI, ModelRegistry } from "@earendil-works/pi-coding-agent";
import type { OAuthLoginCallbacks } from "@earendil-works/pi-ai";
import modelsData from "./models.json" with { type: "json" };
import patchData from "./patch.json" with { type: "json" };
import configData from "./config.json" with { type: "json" };
import fs from "fs";
import os from "os";
import path from "path";

// ─── Usage/Plan Types ────────────────────────────────────────────────────────

const USAGE_THROTTLE_MS = 30_000;
const USAGE_FETCH_TIMEOUT_MS = 5000;
const END_SETTLE_MS = 2000;
const IDLE_POLL_MS = 45_000;

let sessionPlan: string | null = null;
let sessionConcurrency: number | null = null;
let sessionOthers: number | null = null;
let activeStreams = 0;
let lastUsageFetchTime = 0;
let usageFetchInFlight = false;
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let endFetchTimer: ReturnType<typeof setTimeout> | null = null;

// ─── Config ───────────────────────────────────────────────────────────────────

const PROVIDER_CONFIG = configData as {
  baseUrl: string;
  api: string;
  apiKey: string;
  headers?: Record<string, string>;
  compat?: Record<string, unknown>;
};

const PROVIDER_ID = "codex-lb";
const BASE_URL = PROVIDER_CONFIG.baseUrl.replace(/\/+$/, "");
const API_KEY_ENV = PROVIDER_CONFIG.apiKey.replace(/^\$/, "");
const MODELS_URL = `${BASE_URL}/models`;
const CACHE_DIR = path.join(os.homedir(), ".pi", "agent", "cache");
const CACHE_PATH = path.join(CACHE_DIR, `${PROVIDER_ID}-models.json`);
const LIVE_FETCH_TIMEOUT_MS = 8000;

// Dashboard API for usage stats
const DASHBOARD_URL = BASE_URL.replace(/\/v1\/?$/, "");
const USAGE_API_URL = `${DASHBOARD_URL}/api/dashboard/overview?timeframe=24h`;

// ─── OAuth (API Key flow) ──────────────────────────────────────────────────────

interface OAuthCredentials {
  access: string;
  refresh: string;
  expires: number;
  [key: string]: unknown;
}

async function loginCodexLb(callbacks: OAuthLoginCallbacks): Promise<OAuthCredentials> {
  const apiKey = await callbacks.onPrompt({
    message: "Enter your codex-lb API key:",
  });
  const key = apiKey.trim();
  if (!key) {
    throw new Error("API key cannot be empty");
  }
  // API keys don't expire
  return { refresh: key, access: key, expires: Date.now() + 100 * 365 * 24 * 60 * 60 * 1000 };
}

function refreshToken(credentials: OAuthCredentials): Promise<OAuthCredentials> {
  return Promise.resolve(credentials);
}

function getApiKey(credentials: OAuthCredentials): string {
  return credentials.access;
}

// ─── Types ────────────────────────────────────────────────────────────────────

interface JsonModel {
  id: string;
  name: string;
  reasoning: boolean;
  input: ("text" | "image")[];
  cost: {
    input: number;
    output: number;
    cacheRead: number;
    cacheWrite: number;
  };
  contextWindow: number;
  maxTokens: number;
  thinkingLevelMap?: Record<string, string | null>;
  compat?: Record<string, unknown>;
}

interface PatchEntry {
  name?: string;
  reasoning?: boolean;
  input?: ("text" | "image")[];
  cost?: {
    input?: number;
    output?: number;
    cacheRead?: number;
    cacheWrite?: number;
  };
  contextWindow?: number;
  maxTokens?: number;
  thinkingLevelMap?: Record<string, string | null>;
  compat?: Record<string, unknown>;
}

type PatchData = Record<string, PatchEntry>;

// OpenAI-compatible /v1/models response
interface V1ModelEntry {
  id: string;
  object?: string;
  created?: number;
  owned_by?: string;
  metadata?: {
    context_window?: number;
    max_context_window?: number;
    input_context_window?: number;
    max_output_tokens?: number;
  };
}

interface V1ModelsResponse {
  object?: string;
  data?: V1ModelEntry[];
  // Codex catalog shape (when client_version is present, per codex-lb PR #1163)
  models?: Array<{
    slug: string;
    display_name?: string;
    description?: string;
    context_window?: number;
    max_context_window?: number;
    input_modalities?: string[];
    supported_in_api?: boolean;
    visibility?: string;
  }>;
}

// ─── Patch Application ────────────────────────────────────────────────────────

function applyPatch(model: JsonModel, patch: PatchEntry): JsonModel {
  const result = { ...model };

  if (patch.name !== undefined) result.name = patch.name;
  if (patch.reasoning !== undefined) result.reasoning = patch.reasoning;
  if (patch.input !== undefined) result.input = patch.input;
  if (patch.contextWindow !== undefined) result.contextWindow = patch.contextWindow;
  if (patch.maxTokens !== undefined) result.maxTokens = patch.maxTokens;
  if (patch.thinkingLevelMap !== undefined) result.thinkingLevelMap = { ...patch.thinkingLevelMap };

  if (patch.cost) {
    result.cost = {
      input: patch.cost.input ?? result.cost.input,
      output: patch.cost.output ?? result.cost.output,
      cacheRead: patch.cost.cacheRead ?? result.cost.cacheRead,
      cacheWrite: patch.cost.cacheWrite ?? result.cost.cacheWrite,
    };
  }
  if (patch.compat) {
    result.compat = { ...(result.compat || {}), ...patch.compat };
  }

  if (!result.reasoning && result.compat?.thinkingFormat) {
    delete result.compat.thinkingFormat;
  }
  if (result.compat && Object.keys(result.compat).length === 0) {
    delete result.compat;
  }

  return result;
}

/** Full pipeline: base models → patch → result */
function buildModels(base: JsonModel[], patch: PatchData): JsonModel[] {
  const modelMap = new Map<string, JsonModel>();

  for (const model of base) {
    modelMap.set(model.id, model);
  }

  for (const [id, patchEntry] of Object.entries(patch)) {
    const existing = modelMap.get(id);
    if (existing) {
      modelMap.set(id, applyPatch(existing, patchEntry));
    }
  }

  return Array.from(modelMap.values());
}

// ─── Stale-While-Revalidate Model Sync ────────────────────────────────────────

const DEFAULT_THINKING_LEVEL_MAP: Record<string, string> = {
  off: "off",
  minimal: "low",
  low: "low",
  medium: "medium",
  high: "high",
  xhigh: "xhigh",
};

const HIDDEN_SLUGS = new Set(["codex-auto-review"]);

/** Transform a model from the Codex catalog shape (`models[]`). */
function transformCodexModel(entry: NonNullable<V1ModelsResponse["models"]>[number]): JsonModel | null {
  if (entry.visibility && entry.visibility !== "list") return null;
  if (HIDDEN_SLUGS.has(entry.slug)) return null;
  const ctx = entry.context_window || entry.max_context_window || 272000;
  const inputModalities = entry.input_modalities ?? ["text", "image"];
  return {
    id: entry.slug,
    name: entry.display_name || entry.slug,
    reasoning: true,
    input: inputModalities.includes("image") ? ["text", "image"] : ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: ctx,
    maxTokens: 128000,
    thinkingLevelMap: { ...DEFAULT_THINKING_LEVEL_MAP },
  };
}

/** Transform a model from the OpenAI-compatible shape (`data[]`). */
function transformV1Model(entry: V1ModelEntry): JsonModel | null {
  const meta = entry.metadata || {};
  return {
    id: entry.id,
    name: entry.id,
    reasoning: true,
    input: ["text", "image"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: meta.context_window || meta.max_context_window || 272000,
    maxTokens: meta.max_output_tokens || 128000,
    thinkingLevelMap: { ...DEFAULT_THINKING_LEVEL_MAP },
  };
}

async function fetchLiveModels(
  apiKey: string,
  signal?: AbortSignal,
): Promise<JsonModel[] | null> {
  try {
    const url = `${MODELS_URL}?client_version=0.144.0`;
    const response = await fetch(url, {
      headers: { Authorization: `Bearer ${apiKey}`, ...PROVIDER_CONFIG.headers },
      signal: signal
        ? AbortSignal.any([AbortSignal.timeout(LIVE_FETCH_TIMEOUT_MS), signal])
        : AbortSignal.timeout(LIVE_FETCH_TIMEOUT_MS),
    });
    if (!response.ok) return null;
    const data = (await response.json()) as V1ModelsResponse;

    // Prefer Codex catalog shape when present (richer metadata)
    let models: JsonModel[] | null = null;
    if (Array.isArray(data.models) && data.models.length > 0) {
      models = data.models
        .map(transformCodexModel)
        .filter((m): m is JsonModel => m !== null);
    }
    // Fall back to OpenAI-compatible shape
    if ((!models || models.length === 0) && Array.isArray(data.data)) {
      models = data.data
        .map(transformV1Model)
        .filter((m): m is JsonModel => m !== null);
    }
    if (!models || models.length === 0) return null;
    return models;
  } catch {
    return null;
  }
}

function loadCachedModels(): JsonModel[] | null {
  try {
    const data = JSON.parse(fs.readFileSync(CACHE_PATH, "utf8"));
    return Array.isArray(data) ? data : null;
  } catch {
    return null;
  }
}

function cacheModels(models: JsonModel[]): void {
  try {
    fs.mkdirSync(CACHE_DIR, { recursive: true });
    fs.writeFileSync(CACHE_PATH, JSON.stringify(models, null, 2) + "\n");
  } catch {
    // Cache write failure is non-fatal
  }
}

/**
 * Merge live models with embedded: live metadata is authoritative, but
 * curated fields (thinkingLevelMap, compat, name) from embedded win so
 * provider-specific curation is preserved.
 */
function mergeWithEmbedded(liveModels: JsonModel[], embeddedModels: JsonModel[]): JsonModel[] {
  const embeddedMap = new Map(embeddedModels.map((m) => [m.id, m]));
  const seen = new Set<string>();
  const result: JsonModel[] = [];
  for (const liveModel of liveModels) {
    const embedded = embeddedMap.get(liveModel.id);
    seen.add(liveModel.id);
    if (embedded) {
      result.push({
        ...liveModel,
        ...embedded,
        cost: {
          input: liveModel.cost.input || embedded.cost.input,
          output: liveModel.cost.output || embedded.cost.output,
          cacheRead: liveModel.cost.cacheRead || embedded.cost.cacheRead,
          cacheWrite: liveModel.cost.cacheWrite || embedded.cost.cacheWrite,
        },
        contextWindow: liveModel.contextWindow || embedded.contextWindow,
      });
    } else {
      result.push(liveModel);
    }
  }
  for (const em of embeddedModels) {
    if (!seen.has(em.id)) {
      result.push(em);
    }
  }
  return result;
}

function loadStaleModels(embeddedModels: JsonModel[]): JsonModel[] {
  const cached = loadCachedModels();
  if (!cached || cached.length === 0) return embeddedModels;

  const cachedMap = new Map(cached.map((m) => [m.id, m]));
  for (const em of embeddedModels) {
    if (!cachedMap.has(em.id)) {
      cached.push(em);
    }
  }
  return cached;
}

async function revalidateModels(
  apiKey: string | undefined,
  embeddedModels: JsonModel[],
  signal?: AbortSignal,
): Promise<JsonModel[] | null> {
  if (!apiKey) return null;
  const liveModels = await fetchLiveModels(apiKey, signal);
  if (!liveModels || liveModels.length === 0) return null;
  const merged = mergeWithEmbedded(liveModels, embeddedModels);
  cacheModels(merged);
  return merged;
}

// ─── API Key Resolution ────────────────────────────────────────────────────────

let cachedApiKey: string | undefined;
let revalidateAbort: AbortController | null = null;
let usageAbort: AbortController | null = null;

async function resolveApiKey(modelRegistry: ModelRegistry): Promise<void> {
  cachedApiKey = (await modelRegistry.getApiKeyForProvider(PROVIDER_ID)) ?? undefined;
  // Fall back to env var if auth.json has no codex-lb key
  if (!cachedApiKey) {
    cachedApiKey = process.env[API_KEY_ENV] ?? undefined;
  }
}

function isCodexLbModel(ctx: any): boolean {
  return ctx.model?.provider === PROVIDER_ID;
}

// ─── Provider Registration ────────────────────────────────────────────────────

function buildProviderConfig(models: JsonModel[]) {
  return {
    name: "Codex LB (Local)",
    baseUrl: BASE_URL,
    apiKey: `$${API_KEY_ENV}`,
    api: PROVIDER_CONFIG.api,
    headers: PROVIDER_CONFIG.headers,
    compat: PROVIDER_CONFIG.compat,
    models,
    oauth: {
      name: "Codex LB (API Key)",
      login: loginCodexLb,
      refreshToken,
      getApiKey,
    },
  };
}

// ─── Usage Footer ──────────────────────────────────────────────────────────────

interface DashboardOverview {
  accounts?: { total?: number; active?: number };
  requests?: { total?: number; rateLimited?: number };
  projections?: { tokens?: number };
  rateLimits?: {
    requests?: { limit?: number; remaining?: number; window_seconds?: number };
    concurrency?: { limit?: number; current?: number };
  };
}

async function fetchUsage(
  apiKey: string | undefined,
  signal?: AbortSignal,
): Promise<DashboardOverview | null> {
  if (!apiKey) return null;
  try {
    const response = await fetch(USAGE_API_URL, {
      headers: { Authorization: `Bearer ${apiKey}`, ...PROVIDER_CONFIG.headers },
      signal: signal
        ? AbortSignal.any([AbortSignal.timeout(USAGE_FETCH_TIMEOUT_MS), signal])
        : AbortSignal.timeout(USAGE_FETCH_TIMEOUT_MS),
    });
    if (!response.ok) return null;
    return (await response.json()) as DashboardOverview;
  } catch {
    return null;
  }
}

function applyUsage(usage: DashboardOverview, ctx: any): void {
  const accounts = usage.accounts;
  const rateLimits = usage.rateLimits;

  if (accounts?.active != null) {
    sessionConcurrency = rateLimits?.concurrency?.limit ?? null;
    sessionOthers = Math.max(0, (accounts.active ?? 0) - activeStreams);
  }
  if (rateLimits?.requests?.remaining != null) {
    sessionPlan = "Codex LB";
  }

  updateUsageStatus(ctx);
  if (activeStreams === 0) {
    resetIdleTimer(ctx);
  }
}

async function throttledFetchUsage(
  apiKey: string | undefined,
  options?: { force?: boolean; signal?: AbortSignal },
): Promise<DashboardOverview | null> {
  const now = Date.now();
  const { force = false, signal } = options ?? {};
  if (!force && (usageFetchInFlight || now - lastUsageFetchTime < USAGE_THROTTLE_MS)) {
    return null;
  }
  usageFetchInFlight = true;
  try {
    const usage = await fetchUsage(apiKey, signal);
    if (usage) {
      lastUsageFetchTime = now;
    }
    return usage;
  } finally {
    usageFetchInFlight = false;
  }
}

function updateUsageStatus(ctx: any): void {
  let model: any;
  try {
    model = ctx.model;
  } catch {
    return;
  }
  if (model?.provider !== PROVIDER_ID) {
    try { ctx.ui.setStatus("codex-lb-usage", undefined); } catch {}
    return;
  }
  if (!sessionPlan) {
    try { ctx.ui.setStatus("codex-lb-usage", undefined); } catch {}
    return;
  }
  const parts: string[] = [];
  if (sessionConcurrency != null) {
    parts.push(`\u27e0 ${(sessionOthers ?? 0) + activeStreams}/${sessionConcurrency}`);
  }
  try {
    ctx.ui.setStatus("codex-lb-usage", ctx.ui.theme.fg("dim", parts.join(" | ")));
  } catch {}
}

function clearUsageStatus(ctx: any): void {
  try { ctx.ui.setStatus("codex-lb-usage", undefined); } catch {}
  sessionPlan = null;
  sessionConcurrency = null;
  sessionOthers = null;
  activeStreams = 0;
  if (idleTimer) {
    clearTimeout(idleTimer);
    idleTimer = null;
  }
  if (endFetchTimer) {
    clearTimeout(endFetchTimer);
    endFetchTimer = null;
  }
}

function resetIdleTimer(ctx: any): void {
  if (idleTimer) clearTimeout(idleTimer);
  const signal = usageAbort?.signal;
  idleTimer = setTimeout(async () => {
    idleTimer = null;
    if (activeStreams > 0) return;
    if (signal?.aborted) return;
    const usage = await throttledFetchUsage(cachedApiKey, { signal });
    if (!usage || signal?.aborted) return;
    applyUsage(usage, ctx);
  }, IDLE_POLL_MS);
}

function scheduleEndFetch(ctx: any): void {
  if (endFetchTimer) clearTimeout(endFetchTimer);
  const signal = usageAbort?.signal;
  endFetchTimer = setTimeout(async () => {
    endFetchTimer = null;
    if (signal?.aborted) return;
    const usage = await throttledFetchUsage(cachedApiKey, { force: true, signal });
    if (!usage || signal?.aborted) return;
    applyUsage(usage, ctx);
  }, END_SETTLE_MS);
}

// ─── Orphaned Tool-Call Repair ────────────────────────────────────────────────

/**
 * Compaction can drop `tool` result messages while keeping the assistant
 * message that issued the tool calls. Responses-style APIs reject requests
 * with orphaned tool_call ids (no matching tool result). This synthesizes
 * placeholder tool results for any orphaned calls before the request fires.
 */
function repairOrphanedToolCalls(payload: Record<string, any>): Record<string, any> | undefined {
  const messages = payload.messages;
  if (!Array.isArray(messages) || messages.length === 0) return undefined;

  const toolCallIds = new Set<string>();
  for (const msg of messages) {
    if (msg.role === "assistant" && Array.isArray(msg.tool_calls)) {
      for (const tc of msg.tool_calls) {
        if (tc.id) toolCallIds.add(tc.id);
      }
    }
  }

  const toolResultIds = new Set<string>();
  for (const msg of messages) {
    if (msg.role === "tool" && msg.tool_call_id) {
      toolResultIds.add(msg.tool_call_id);
    }
  }

  const orphanedIds = [...toolCallIds].filter((id) => !toolResultIds.has(id));
  if (orphanedIds.length === 0) return undefined;

  const newMessages = [...messages];
  let insertOffset = 0;

  for (let i = 0; i < messages.length; i++) {
    const msg = messages[i];
    if (msg.role !== "assistant" || !Array.isArray(msg.tool_calls)) continue;

    const orphanedCalls = msg.tool_calls.filter((tc: any) => orphanedIds.includes(tc.id));
    if (orphanedCalls.length === 0) continue;

    const insertIdx = i + insertOffset + 1;
    const syntheticResults = orphanedCalls.map((tc: any) => ({
      role: "tool",
      tool_call_id: tc.id,
      content: "[tool result was lost during context compaction]",
    }));

    newMessages.splice(insertIdx, 0, ...syntheticResults);
    insertOffset += orphanedCalls.length;
  }

  return { ...payload, messages: newMessages };
}

// ─── Extension Entry Point ────────────────────────────────────────────────────

export default function (pi: ExtensionAPI) {
  const embeddedModels = modelsData as JsonModel[];
  const patches = patchData as PatchData;

  const staleBase = loadStaleModels(embeddedModels);
  const staleModels = buildModels(staleBase, patches);

  pi.registerProvider(PROVIDER_ID, buildProviderConfig(staleModels));

  pi.on("before_provider_request", (event) => {
    const p = event.payload as Record<string, any>;
    const model: string = p.model ?? "";
    // Only repair for codex-lb models
    if (!model) return;
    const repaired = repairOrphanedToolCalls(p);
    if (repaired) return repaired;
  });

  pi.on("session_start", async (_event, ctx) => {
    revalidateAbort?.abort();
    revalidateAbort = new AbortController();
    usageAbort?.abort();
    usageAbort = new AbortController();
    const signal = revalidateAbort.signal;
    resolveApiKey(ctx.modelRegistry).then(async () => {
      revalidateModels(cachedApiKey, embeddedModels, signal).then((freshBase) => {
        if (freshBase && !signal.aborted) {
          pi.registerProvider(PROVIDER_ID, buildProviderConfig(buildModels(freshBase, patches)));
        }
      });

      if (!isCodexLbModel(ctx)) {
        clearUsageStatus(ctx);
        return;
      }

      const usage = await throttledFetchUsage(cachedApiKey, { force: true, signal });
      if (usage && !signal.aborted) {
        applyUsage(usage, ctx);
      }
    });
  });

  pi.on("model_select", (event, ctx) => {
    if (event.model?.provider === PROVIDER_ID) {
      throttledFetchUsage(cachedApiKey, { force: true }).then((usage) => {
        if (usage) {
          applyUsage(usage, ctx);
        } else {
          updateUsageStatus(ctx);
        }
      });
    } else {
      clearUsageStatus(ctx);
    }
  });

  pi.on("agent_start", async (_event, ctx) => {
    if (!isCodexLbModel(ctx)) return;
    if (idleTimer) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
    activeStreams++;
    updateUsageStatus(ctx);
  });

  pi.on("agent_end", async (_event, ctx) => {
    if (!isCodexLbModel(ctx)) return;
    activeStreams = Math.max(0, activeStreams - 1);
    updateUsageStatus(ctx);
    scheduleEndFetch(ctx);
  });

  pi.on("session_tree", async (_event, ctx) => {
    updateUsageStatus(ctx);
  });

  pi.on("session_shutdown", () => {
    revalidateAbort?.abort();
    usageAbort?.abort();
    usageAbort = null;
    activeStreams = 0;
    if (idleTimer) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
    if (endFetchTimer) {
      clearTimeout(endFetchTimer);
      endFetchTimer = null;
    }
  });
}
