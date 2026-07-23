/**
 * Codex LB Provider
 *
 * codex-lb (https://github.com/Soju06/codex-lb) proxies the ChatGPT Codex
 * backend. This extension registers a codex-lb provider that uses Pi's
 * openai-codex-responses transport, redirecting only the base URL to a local
 * codex-lb instance, AND restores the usage statusline + /codex-lb-status
 * command (polling /v1/usage for pool + upstream credit windows).
 *
 * Auth bridge: Pi's codex transport parses the API key as a ChatGPT JWT
 * (extractAccountId throws on non-JWT keys). codex-lb uses its own sk-clb-
 * keys and ignores the client's chatgpt-account-id. So each streamSimple
 * call mints a unique fake JWT mapped to the real key; a one-time fetch
 * wrapper swaps the bearer back by exact map lookup (concurrency-safe). The
 * mapping is deleted when the stream settles (done/error), bounding growth.
 * SSE transport only.
 *
 * Statusline modes (/codex-lb-status statusline on|off|auto):
 *   on   — always render the footer (any model)
 *   off  — never render the footer
 *   auto — render only while a codex-lb model is active (default)
 *
 * Auth: `export CODEX_LB_API_KEY=...`, or `/login codex-lb`.
 */
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { openAICodexResponsesApi, clampThinkingLevel } from "@earendil-works/pi-ai/compat";
import modelsData from "./models.json" with { type: "json" };
import config from "./config.json" with { type: "json" };

const { stream: codexStream } = openAICodexResponsesApi();

const PROVIDER_ID = "codex-lb";
// Derive the usage endpoint from the base URL's origin so any baseUrl shape
// (e.g. /backend-api, /backend-api/codex/responses) resolves to the host root,
// not a mangled path like .../codex/responses/v1/usage.
const USAGE_API_URL = (() => {
  try { return new URL(config.baseUrl).origin + "/v1/usage"; }
  catch { return config.baseUrl.replace(/^(https?:\/\/[^/]+).*/, "$1") + "/v1/usage"; }
})();
const API_KEY_ENV = config.apiKey.replace(/^\$/, "");

// ─── Auth bridge (fake JWT + fetch swap) ──────────────────────────────────────

// Fake-JWT payload (base64 of {"https://api.openai.com/auth":{"chatgpt_account_id":"codex-lb"}}).
// extractAccountId reads only parts[1]; the signature segments (parts[2]) carries
// a per-call nonce so each stream's bearer is unique (concurrency-safe).
const FAKE_JWT_PAYLOAD =
  "eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9hY2NvdW50X2lkIjoiY29kZXgtbGIifX0=";

// fake-JWT-bearer -> real sk-clb- key. Persisted on globalThis so a module
// reload reuses the same map the (still-installed) wrapper reads, and so the
// wrapper installs only once across reloads (idempotent marker).
const keyMap: Map<string, string> =
  (globalThis as any).__codexLbKeyMap ??
  ((globalThis as any).__codexLbKeyMap = new Map<string, string>());

// Nonce counter persisted on globalThis so a module reload cannot recreate a
// token that collides with a still-live stream from the previous instance.
const nonceState: { n: number } =
  (globalThis as any).__codexLbNonce ?? ((globalThis as any).__codexLbNonce = { n: 0 });

function patchFetch(): void {
  const fetchFn = globalThis.fetch as any;
  if (fetchFn?.__codexLbPatched) return;
  const realFetch = globalThis.fetch;
  const wrapper = async (input: any, init: any) => {
    if (init?.headers) {
      const headers = new Headers(init.headers);
      const auth = headers.get("authorization");
      if (auth?.startsWith("Bearer codexlb.")) {
        const realKey = keyMap.get(auth.slice("Bearer ".length));
        if (realKey) {
          headers.set("authorization", `Bearer ${realKey}`);
          return realFetch(input, { ...init, headers });
        }
      }
    }
    return realFetch(input, init);
  };
  (wrapper as any).__codexLbPatched = true;
  (globalThis as any).fetch = wrapper;
}

// ─── Models (embedded catalog) ─────────────────────────────────────────────────

const models = modelsData.map(
  ({ api: _api, baseUrl: _baseUrl, provider: _provider, ...model }) => model,
);

// ─── Usage / Statusline ───────────────────────────────────────────────────────

const USAGE_THROTTLE_MS = 30_000;
const USAGE_FETCH_TIMEOUT_MS = 5000;
const END_SETTLE_MS = 2000;
const IDLE_POLL_MS = 45_000;
const USAGE_CACHE_TTL_MS = 5 * 60 * 1000;
const COMMAND_DEFAULT_TIMEOUT_MS = 15_000;
const BAR_SEGMENTS = 20;
const STATUS_KEY = "codex-lb-usage";

type StatuslineMode = "auto" | "on" | "off";

let sessionPlan: string | null = null;
let cachedUsage: { createdAt: number; payload: V1UsagePayload } | null = null;
let activeStreams = 0;
// LIFO stack recording whether each in-flight agent run touched codex-lb
// (started on it or switched to it mid-run), so agent_end decrements correctly
// even if the model changed mid-run.
const codexRunStack: boolean[] = [];
let lastUsageFetchTime = 0;
let usageFetchInFlight = false;
// Serializes ALL usage fetches so they apply in start order (newest last) and
// lastUsageFetchTime stays monotonic — no stale response can overwrite newer.
let usageFetchChain: Promise<V1UsagePayload | null> = Promise.resolve(null);
// statusline display mode: on=always, off=never, auto=only on codex-lb models.
let statuslineMode: StatuslineMode = "auto";
let idleTimer: ReturnType<typeof setTimeout> | null = null;
let endFetchTimer: ReturnType<typeof setTimeout> | null = null;
let cachedApiKey: string | undefined;
let usageAbort: AbortController | null = null;

interface V1UsageLimitResponse {
  limit_type: string;
  limit_window: string;
  max_value: number;
  current_value: number;
  remaining_value: number;
  model_filter: string | null;
  reset_at: string;
  source: string;
}

interface AccountPoolUsage { primary: number | null; secondary: number | null }

interface V1UsagePayload {
  request_count: number;
  total_tokens: number;
  cached_input_tokens: number;
  total_cost_usd: number;
  limits: V1UsageLimitResponse[];
  upstream_limits: V1UsageLimitResponse[];
  account_pool_usage: AccountPoolUsage | null;
}

async function fetchUsage(apiKey: string | undefined, signal?: AbortSignal, timeoutMs: number = USAGE_FETCH_TIMEOUT_MS): Promise<V1UsagePayload | null> {
  if (!apiKey) return null;
  try {
    const response = await fetch(USAGE_API_URL, {
      headers: { Authorization: `Bearer ${apiKey}` },
      signal: signal ? AbortSignal.any([AbortSignal.timeout(timeoutMs), signal]) : AbortSignal.timeout(timeoutMs),
    });
    if (!response.ok) return null;
    return (await response.json()) as V1UsagePayload;
  } catch { return null; }
}

function clampPercent(value: number): number {
  if (!Number.isFinite(value)) return 0;
  return Math.min(100, Math.max(0, value));
}

function progressBar(percentRemaining: number): string {
  const filled = Math.round((clampPercent(percentRemaining) / 100) * BAR_SEGMENTS);
  return `[${"█".repeat(filled)}${"░".repeat(BAR_SEGMENTS - filled)}]`;
}

function formatReset(iso: string | null | undefined): string {
  if (!iso) return "";
  const reset = new Date(iso);
  if (Number.isNaN(reset.getTime())) return "";
  const now = new Date();
  const time = `${reset.getHours().toString().padStart(2, "0")}:${reset.getMinutes().toString().padStart(2, "0")}`;
  if (reset.toDateString() === now.toDateString()) return `(resets ${time})`;
  const day = reset.getDate().toString();
  const month = reset.toLocaleDateString(undefined, { month: "short" });
  return `(resets ${time} on ${day} ${month})`;
}

function formatResetShort(iso: string | null | undefined): string {
  if (!iso) return "";
  const reset = new Date(iso);
  if (Number.isNaN(reset.getTime())) return "";
  const secs = Math.round((reset.getTime() - Date.now()) / 1000);
  if (secs <= 0) return "now";
  const days = Math.floor(secs / 86400);
  const hours = Math.floor((secs % 86400) / 3600);
  const mins = Math.floor((secs % 3600) / 60);
  if (days > 0 && hours > 0) return `${days}d${hours}h`;
  if (days > 0) return `${days}d`;
  if (hours > 0) return `${hours}h`;
  return `${mins}m`;
}

const WINDOW_LABELS: Record<string, { full: string; compact: string }> = {
  "5h": { full: "5h", compact: "5h" },
  daily: { full: "Daily", compact: "1d" },
  "7d": { full: "Weekly", compact: "wk" },
  weekly: { full: "Weekly", compact: "wk" },
  monthly: { full: "Monthly", compact: "mo" },
};

function windowLabel(limitWindow: string | null | undefined, fallback: "5h" | "weekly" | "monthly", compact = false): string {
  if (limitWindow && WINDOW_LABELS[limitWindow]) return compact ? WINDOW_LABELS[limitWindow].compact : WINDOW_LABELS[limitWindow].full;
  if (compact) return fallback === "weekly" ? "wk" : fallback === "monthly" ? "mo" : fallback;
  return fallback === "5h" ? "5h" : fallback === "weekly" ? "Weekly" : "Monthly";
}

function aggregateLimit(payload: V1UsagePayload, ...windows: string[]): V1UsageLimitResponse | null {
  const limits = payload.upstream_limits.length > 0 ? payload.upstream_limits : payload.limits;
  for (const w of windows) {
    const limit = limits.find((l) => !l.model_filter && l.limit_window === w);
    if (limit) return limit;
  }
  return null;
}

function limitRemainingPercent(payload: V1UsagePayload, ...windows: string[]): number | null {
  const limit = aggregateLimit(payload, ...windows);
  if (!limit || limit.max_value <= 0) return null;
  return clampPercent((limit.remaining_value / limit.max_value) * 100);
}

function formatWindowLine(limit: V1UsageLimitResponse | null, fallback: "5h" | "weekly" | "monthly", remainingOverride?: number | null): string {
  const remaining = remainingOverride != null ? clampPercent(remainingOverride) : limit && limit.max_value > 0 ? clampPercent((limit.remaining_value / limit.max_value) * 100) : null;
  if (remaining == null) return "";
  const label = `${windowLabel(limit?.limit_window, fallback)} limit:`;
  const reset = formatReset(limit?.reset_at);
  return `  ${label.padEnd(28)}${progressBar(remaining)} ${remaining.toFixed(0)}% left ${reset}`.trimEnd();
}

function formatCodexLbUsageReport(payload: V1UsagePayload, fromCache: boolean): string {
  const lines: string[] = ["  >_ Codex LB Usage", ""];
  const pool = payload.account_pool_usage;
  const primary = formatWindowLine(aggregateLimit(payload, "5h", "daily"), "5h", pool?.primary ?? limitRemainingPercent(payload, "5h", "daily"));
  if (primary) lines.push(primary);
  const secondary = formatWindowLine(aggregateLimit(payload, "7d", "weekly"), "weekly", pool?.secondary ?? limitRemainingPercent(payload, "7d", "weekly"));
  if (secondary) lines.push(secondary);
  const monthly = formatWindowLine(aggregateLimit(payload, "monthly"), "monthly");
  if (monthly) lines.push(monthly);
  if (payload.request_count || payload.total_tokens || payload.total_cost_usd) {
    if (lines.length > 2) lines.push("");
    lines.push(`  ${"Requests:".padEnd(28)}${payload.request_count.toLocaleString()}`);
    lines.push(`  ${"Tokens:".padEnd(28)}${payload.total_tokens.toLocaleString()}`);
    if (payload.cached_input_tokens) lines.push(`  ${"  cached:".padEnd(28)}${payload.cached_input_tokens.toLocaleString()}`);
    if (payload.total_cost_usd) lines.push(`  ${"Cost (USD):".padEnd(28)}$${payload.total_cost_usd.toFixed(2)}`);
  }
  if (fromCache) { lines.push(""); lines.push("  (cached — use /codex-lb-status --refresh to update)"); }
  return lines.join("\n");
}

const USAGE_COLOR_THRESHOLDS: Array<{ max: number; color: "success" | "warning" | "error" }> = [
  { max: 20, color: "error" },
  { max: 50, color: "warning" },
  { max: 101, color: "success" },
];

function usageColor(remainingPercent: number): "success" | "warning" | "error" {
  const pct = clampPercent(remainingPercent);
  return (USAGE_COLOR_THRESHOLDS.find((t) => pct < t.max) ?? USAGE_COLOR_THRESHOLDS[USAGE_COLOR_THRESHOLDS.length - 1]).color;
}

interface StatuslineSegment { text: string; color?: "success" | "warning" | "error" }

function formatCodexLbUsageStatusline(payload: V1UsagePayload): StatuslineSegment[] | null {
  const pool = payload.account_pool_usage;
  const primaryLimit = aggregateLimit(payload, "5h", "daily");
  const secondaryLimit = aggregateLimit(payload, "7d", "weekly");
  const primary = pool?.primary ?? limitRemainingPercent(payload, "5h", "daily");
  const secondary = pool?.secondary ?? limitRemainingPercent(payload, "7d", "weekly");
  const segments: StatuslineSegment[] = [];
  if (primary != null) {
    const pct = clampPercent(primary);
    const reset = formatResetShort(primaryLimit?.reset_at);
    const label = windowLabel(primaryLimit?.limit_window, "5h", true);
    segments.push({ text: "⧗ " }, { text: `${pct.toFixed(0)}%`, color: usageColor(pct) }, { text: ` ${label}${reset ? " " + reset : ""}` });
  }
  if (secondary != null) {
    const pct = clampPercent(secondary);
    const reset = formatResetShort(secondaryLimit?.reset_at);
    const label = windowLabel(secondaryLimit?.limit_window, "weekly", true);
    if (segments.length > 0) segments.push({ text: " " });
    segments.push({ text: `${pct.toFixed(0)}%`, color: usageColor(pct) }, { text: ` ${label}${reset ? " " + reset : ""}` });
  }
  return segments.length > 0 ? segments : null;
}

function storeUsage(payload: V1UsagePayload): void {
  cachedUsage = { createdAt: Date.now(), payload };
  sessionPlan = "Codex LB";
}

function applyUsage(payload: V1UsagePayload, ctx: any): void {
  if (!usageAbort || usageAbort.signal.aborted) return; // session shut down
  storeUsage(payload);
  updateUsageStatus(ctx);
  if (activeStreams === 0 && statuslineMode !== "off") resetIdleTimer(ctx);
}

async function throttledFetchUsage(apiKey: string | undefined, options?: { force?: boolean; signal?: AbortSignal; timeoutMs?: number }): Promise<V1UsagePayload | null> {
  const now = Date.now();
  const { force = false, signal, timeoutMs } = options ?? {};
  if (!force && (usageFetchInFlight || now - lastUsageFetchTime < USAGE_THROTTLE_MS)) return null;
  if (!force) usageFetchInFlight = true;
  // Route ALL usage fetches through one chain so they execute sequentially:
  // newest starts last, completes last, applies last — no stale overwrite,
  // and lastUsageFetchTime advances monotonically.
  usageFetchChain = usageFetchChain.catch(() => null).then(async () => {
    const usage = await fetchUsage(apiKey, signal, timeoutMs);
    if (usage) lastUsageFetchTime = Date.now();
    return usage;
  });
  try {
    return await usageFetchChain;
  } finally {
    if (!force) usageFetchInFlight = false;
  }
}

/** Fetch + apply for background triggers. Guards against the invocation's own
 *  signal aborting (session replaced) and the controller being replaced
 *  (signal identity). Re-arms the idle timer on a transient failure so polling
 *  is self-sustaining (skipped while the statusline is off). */
async function refreshUsage(ctx: any, opts: { force?: boolean; signal?: AbortSignal; onEmpty?: boolean } = {}): Promise<void> {
  if (opts.signal?.aborted) return;
  // Resolve the live key each poll so /login or /logout take effect immediately.
  const key = await currentApiKey(ctx);
  if (opts.signal?.aborted) return; // session replaced during key resolution
  if (!usageAbort || usageAbort.signal !== opts.signal) return;
  const usage = await throttledFetchUsage(key, opts);
  if (opts.signal?.aborted) return; // invocation's controller aborted (session replaced)
  if (!usageAbort || usageAbort.signal !== opts.signal || usageAbort.signal.aborted) return;
  if (usage) applyUsage(usage, ctx); // applyUsage re-arms idle timer on success when idle
  else if (opts.onEmpty) updateUsageStatus(ctx);
  // Sustain idle polling across transient failures (applyUsage already re-arms
  // on success); skip while the statusline is off.
  if (!usage && activeStreams === 0 && statuslineMode !== "off") resetIdleTimer(ctx);
}

function getCachedUsage(): V1UsagePayload | null {
  if (cachedUsage && Date.now() - cachedUsage.createdAt < USAGE_CACHE_TTL_MS) return cachedUsage.payload;
  return null;
}

function updateUsageStatus(ctx: any): void {
  // off → never; auto → only while a codex-lb model is active; on → always.
  let model: any;
  try { model = ctx.model; } catch { model = undefined; }
  if (statuslineMode === "off" || (statuslineMode === "auto" && model?.provider !== PROVIDER_ID)) {
    try { ctx.ui.setStatus(STATUS_KEY, undefined); } catch {}
    return;
  }
  if (!sessionPlan || !cachedUsage) { try { ctx.ui.setStatus(STATUS_KEY, undefined); } catch {} return; }
  try {
    const segments = formatCodexLbUsageStatusline(cachedUsage.payload);
    if (!segments) { ctx.ui.setStatus(STATUS_KEY, undefined); return; }
    const rendered = segments.map((s) => ctx.ui.theme.fg(s.color ?? "dim", s.text)).join("");
    ctx.ui.setStatus(STATUS_KEY, rendered);
  } catch {}
}

function resetIdleTimer(ctx: any): void {
  if (!usageAbort || statuslineMode === "off") return; // shut down or statusline off
  if (idleTimer) clearTimeout(idleTimer);
  const signal = usageAbort.signal;
  idleTimer = setTimeout(() => {
    idleTimer = null;
    if (activeStreams > 0) return;
    refreshUsage(ctx, { signal });
  }, IDLE_POLL_MS);
}

function scheduleEndFetch(ctx: any): void {
  if (endFetchTimer) clearTimeout(endFetchTimer);
  const signal = usageAbort?.signal;
  endFetchTimer = setTimeout(() => {
    endFetchTimer = null;
    if (!signal || signal.aborted) return;
    refreshUsage(ctx, { force: true, signal });
  }, END_SETTLE_MS);
}

// ─── /codex-lb-status command ─────────────────────────────────────────────────

const COMMAND_NAME = "codex-lb-status";

interface CommandCompletion { value: string; label: string; description?: string }

const FIRST_COMPLETIONS: readonly CommandCompletion[] = [
  { value: "statusline ", label: "statusline", description: "Set statusline mode: on|off|auto" },
  { value: "--refresh", label: "--refresh", description: "Refresh usage instead of cached data" },
  { value: "--no-statusline", label: "--no-statusline", description: "Do not update the statusline for this run" },
  { value: "--timeout ", label: "--timeout", description: "Set query timeout in seconds" },
];

const MODE_COMPLETIONS: readonly CommandCompletion[] = [
  { value: "on", label: "on", description: "Always show the statusline (any model)" },
  { value: "off", label: "off", description: "Never show the statusline" },
  { value: "auto", label: "auto", description: "Show only on codex-lb models (default)" },
];

interface ParsedCommandArgs { subcommand?: "statusline"; mode?: StatuslineMode; refresh: boolean; statusline: boolean; timeoutMs: number }

function parseCommandArgs(args: string): { ok: true; value: ParsedCommandArgs } | { ok: false; error: string } {
  const tokens = args.trim().split(/\s+/).filter(Boolean);
  if (tokens.length === 0) return { ok: true, value: { refresh: false, statusline: true, timeoutMs: COMMAND_DEFAULT_TIMEOUT_MS } };
  // statusline <on|off|auto> subcommand
  if (tokens[0] === "statusline") {
    const val = tokens[1];
    if (val === "on" || val === "off" || val === "auto") {
      return { ok: true, value: { subcommand: "statusline", mode: val, refresh: false, statusline: true, timeoutMs: COMMAND_DEFAULT_TIMEOUT_MS } };
    }
    return { ok: false, error: "Usage: /codex-lb-status statusline on|off|auto" };
  }
  // flag form
  let refresh = false, statusline = true, timeoutMs = COMMAND_DEFAULT_TIMEOUT_MS;
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    if (token === "--no-statusline") { statusline = false; continue; }
    if (token === "--refresh") { refresh = true; continue; }
    if (token === "--timeout") {
      const raw = tokens[i + 1];
      if (!raw) return { ok: false, error: "Usage: /codex-lb-status [--refresh] [--timeout seconds]" };
      const n = Number(raw);
      if (!Number.isFinite(n) || n <= 0 || n > 120) return { ok: false, error: "--timeout must be a number of seconds between 1 and 120." };
      timeoutMs = Math.round(n * 1000); i += 1; continue;
    }
    return { ok: false, error: `Unknown option: ${token}. Usage: /codex-lb-status [statusline on|off|auto] [--refresh] [--no-statusline] [--timeout seconds]` };
  }
  return { ok: true, value: { refresh, statusline, timeoutMs } };
}

function completeCommandArgs(prefix: string): CommandCompletion[] | null {
  const tokens = prefix.trimEnd().split(/\s+/).filter(Boolean);
  const trailingSpace = /\s$/.test(prefix);
  // Completing the first token (statusline subcommand or a flag)
  if (tokens.length === 0 || (tokens.length === 1 && !trailingSpace)) {
    const current = tokens[0] ?? "";
    const matches = FIRST_COMPLETIONS.filter((c) => c.value.startsWith(current));
    return matches.length > 0 ? matches : null;
  }
  // statusline <mode> completion
  if (tokens[0] === "statusline") {
    if (tokens.length === 1 && trailingSpace) {
      return MODE_COMPLETIONS.map((m) => ({ ...m, value: `${prefix}${m.value}` }));
    }
    if (tokens.length === 2 && !trailingSpace) {
      const current = tokens[1];
      const matches = MODE_COMPLETIONS.filter((m) => m.value.startsWith(current));
      if (matches.length === 0) return null;
      const base = prefix.slice(0, prefix.length - current.length);
      return matches.map((m) => ({ ...m, value: `${base}${m.value}` }));
    }
    return null;
  }
  // --timeout <value> takes a numeric argument (no flag completion after it)
  const last = tokens[tokens.length - 1];
  if (last === "--timeout" && trailingSpace) return null;
  if (!trailingSpace && tokens[tokens.length - 2] === "--timeout") return null;
  // Completing a subsequent flag
  const current = trailingSpace ? "" : last;
  if (current && !current.startsWith("-")) return null;
  const matches = FIRST_COMPLETIONS.filter((c) => c.value.startsWith(current) && c.value !== "statusline ");
  if (matches.length === 0) return null;
  const base = trailingSpace ? prefix : prefix.slice(0, prefix.length - current.length);
  return matches.map((c) => ({ ...c, value: `${base}${c.value}` }));
}

async function runUsageCommand(args: string, ctx: any): Promise<void> {
  const parsed = parseCommandArgs(args);
  if (!parsed.ok) { ctx.ui.notify(parsed.error, "warning"); return; }
  const opts = parsed.value;
  // statusline mode subcommand
  if (opts.subcommand === "statusline" && opts.mode) {
    statuslineMode = opts.mode;
    if (statuslineMode === "off") {
      if (idleTimer) { clearTimeout(idleTimer); idleTimer = null; }
      updateUsageStatus(ctx); // hides the footer
    } else {
      updateUsageStatus(ctx); // render from cache immediately (on/auto)
      const signal = usageAbort?.signal;
      refreshUsage(ctx, { force: true, signal, onEmpty: true }); // fetch fresh + render
    }
    ctx.ui.notify(`Codex LB statusline: ${statuslineMode}`, "info");
    return;
  }
  const cached = getCachedUsage();
  if (cached && !opts.refresh) {
    if (opts.statusline) { updateUsageStatus(ctx); if (activeStreams === 0 && statuslineMode !== "off") resetIdleTimer(ctx); }
    ctx.ui.notify(formatCodexLbUsageReport(cached, true), "info");
    return;
  }
  const signal = usageAbort?.signal;
  if (opts.statusline) { try { ctx.ui.setStatus(STATUS_KEY, "checking"); } catch {} }
  const key = await currentApiKey(ctx);
  if (signal?.aborted) return; // session replaced/shutdown during key resolution
  const fetched = await throttledFetchUsage(key, { force: true, signal, timeoutMs: opts.timeoutMs });
  if (signal?.aborted) return; // shutdown aborted the fetch — don't touch stale UI
  if (!fetched) {
    if (opts.statusline) { updateUsageStatus(ctx); if (activeStreams === 0 && statuslineMode !== "off") resetIdleTimer(ctx); }
    ctx.ui.notify("Unable to read Codex LB usage. Check that codex-lb is running and the API key is valid.", "error");
    return;
  }
  storeUsage(fetched);
  if (opts.statusline) { updateUsageStatus(ctx); if (activeStreams === 0 && statuslineMode !== "off") resetIdleTimer(ctx); }
  ctx.ui.notify(formatCodexLbUsageReport(fetched, false), "info");
}

// ─── Extension Entry Point ────────────────────────────────────────────────────

function isCodexLbModel(ctx: any): boolean {
  return ctx.model?.provider === PROVIDER_ID;
}

async function resolveApiKey(modelRegistry: any): Promise<void> {
  cachedApiKey = (await modelRegistry.getApiKeyForProvider(PROVIDER_ID)) ?? undefined;
  if (!cachedApiKey) cachedApiKey = process.env[API_KEY_ENV] ?? undefined;
}

/** Resolve the live provider key right before a usage fetch so `/login` or
 *  `/logout` codex-lb (which don't restart the session) take effect immediately.
 *  Falls back to the module cache if the registry is unavailable. */
async function currentApiKey(ctx: any): Promise<string | undefined> {
  const registry = ctx?.modelRegistry;
  if (!registry?.getProviderAuth) return cachedApiKey;
  try {
    // getProviderAuth does NOT swallow resolution errors (unlike
    // getApiKeyForProvider), so a successful `undefined` after /logout is
    // authoritative and must clear the cache — not fall back to the stale key.
    const key = (await registry.getProviderAuth(PROVIDER_ID))?.auth?.apiKey;
    cachedApiKey = key ?? undefined;
    return cachedApiKey;
  } catch {
    return cachedApiKey;
  }
}

export default function (pi: ExtensionAPI) {
  pi.registerProvider(PROVIDER_ID, {
    name: "Codex LB",
    baseUrl: config.baseUrl,
    api: "openai-codex-responses",
    apiKey: config.apiKey,
    models,
    streamSimple: (model, context, options) => {
      const realKey = options?.apiKey;
      if (!realKey) throw new Error(`No API key for provider: ${model.provider}`);
      cachedApiKey = realKey;
      patchFetch();
      const fakeJwt = "codexlb." + FAKE_JWT_PAYLOAD + "." + Date.now().toString(36) + "-" + (nonceState.n++).toString(36);
      keyMap.set(fakeJwt, realKey);
      const resultStream = codexStream(model, context, { ...options, apiKey: fakeJwt, transport: "sse", reasoningEffort: (() => {
        const clamped = options?.reasoning ? clampThinkingLevel(model, options.reasoning) : undefined;
        return clamped === "off" ? undefined : clamped;
      })() });
      // Clean up the mapping when the stream settles (done/error). result() is a
      // passive observer promise (does not consume iteration); this survives
      // the full retry loop (retries precede the terminal event).
      resultStream.result().finally(() => { keyMap.delete(fakeJwt); }).catch(() => {});
      return resultStream;
    },
  });

  pi.registerCommand(COMMAND_NAME, {
    description: "Show Codex LB rate-limit windows and remaining quota",
    getArgumentCompletions: completeCommandArgs,
    handler: async (args, ctx) => { await runUsageCommand(args, ctx); },
  });

  pi.on("session_start", async (_event, ctx) => {
    usageAbort?.abort();
    usageAbort = new AbortController();
    if (idleTimer) { clearTimeout(idleTimer); idleTimer = null; }
    if (endFetchTimer) { clearTimeout(endFetchTimer); endFetchTimer = null; }
    codexRunStack.length = 0;
    const signal = usageAbort.signal;
    resolveApiKey(ctx.modelRegistry).then(() => refreshUsage(ctx, { force: true, signal, onEmpty: true }));
  });

  pi.on("model_select", (event, ctx) => {
    if (event.model?.provider === PROVIDER_ID) {
      // A model change can land mid-run (between turns). If the active run
      // wasn't already counted as codex-lb, count it now so agent_end will
      // decrement and idle polling stays suppressed for the rest of the run.
      if (codexRunStack.length > 0 && !codexRunStack[codexRunStack.length - 1]) {
        codexRunStack[codexRunStack.length - 1] = true;
        activeStreams++;
        if (idleTimer) { clearTimeout(idleTimer); idleTimer = null; }
      }
      const signal = usageAbort?.signal;
      refreshUsage(ctx, { force: true, signal, onEmpty: true });
    } else {
      updateUsageStatus(ctx);
    }
  });

  pi.on("agent_start", async (_event, ctx) => {
    const isCodex = isCodexLbModel(ctx);
    codexRunStack.push(isCodex);
    if (isCodex) {
      if (idleTimer) { clearTimeout(idleTimer); idleTimer = null; }
      activeStreams++;
    }
    updateUsageStatus(ctx);
  });

  pi.on("agent_end", async (_event, ctx) => {
    const startedCodex = codexRunStack.pop() ?? false;
    if (startedCodex) {
      activeStreams = Math.max(0, activeStreams - 1);
      scheduleEndFetch(ctx);
    }
    updateUsageStatus(ctx);
  });

  pi.on("session_tree", async (_event, ctx) => { updateUsageStatus(ctx); });

  pi.on("session_shutdown", () => {
    usageAbort?.abort();
    usageAbort = null;
    activeStreams = 0;
    codexRunStack.length = 0;
    if (idleTimer) { clearTimeout(idleTimer); idleTimer = null; }
    if (endFetchTimer) { clearTimeout(endFetchTimer); endFetchTimer = null; }
  });
}