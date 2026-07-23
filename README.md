# pi-codex-lb-provider

A minimal pi extension for [codex-lb](https://github.com/Soju06/codex-lb) that
uses Pi's `openai-codex-responses` transport, redirecting only the base URL to
a local codex-lb instance.

## How it works

- **Transport**: `openai-codex-responses` (the Codex backend protocol). The
  base URL is `http://localhost:2455/backend-api`, which the transport
  resolves to `/backend-api/codex/responses` — the path codex-lb proxies to
  the ChatGPT Codex backend.
- **Catalog**: embedded in `models.json` (7 codex models with their built-in
  `thinkingLevelMap`, `cost`, and `compat`). Pi's extension loader does not
  resolve pi-ai's wildcard `./providers/*` subpaths, so the catalog is
  embedded rather than imported at runtime.
- **Transport helpers** (`openAICodexResponsesApi`, `clampThinkingLevel`)
  are imported from `@earendil-works/pi-ai/compat`, which pi's loader resolves.

### Auth bridge

Pi's codex transport parses the API key as a ChatGPT JWT to extract a
`chatgpt-account-id` header (`extractAccountId` throws on non-JWT keys).
codex-lb uses its own `sk-clb-` API keys and ignores the client's
`chatgpt-account-id` (it injects its own pooled account upstream, and strips
the client's `Authorization`/`chatgpt-account-id` headers).

So each `streamSimple` call mints a **unique fake JWT** (same payload, unique
signature segment) mapped to the real key, and a one-time global `fetch`
wrapper swaps the bearer back to the real `sk-clb-` key by **exact map
lookup**. Per-invocation tokens make concurrent/lazy streams concurrency-safe
— each fetch resolves its own key, never another stream's. The wrapper only
touches requests whose bearer is a known fake JWT, so unrelated`/codex/responses` calls (e.g. the built-in `openai-codex` provider) pass
through unchanged. It installs once (idempotent marker survives module
reloads).

SSE transport only (`transport: "sse"`). The WebSocket path sends the key via
the WS handshake, which the `fetch` wrapper can't cover; codex-lb's SSE path
is fully functional without it.

## Installation

```bash
pi install git:github.com/seeyabye/pi-codex-lb-provider
```

Or try without installing:

```bash
pi -e git:github.com/seeyabye/pi-codex-lb-provider
```

## Configuration

### API key (pick one)

**Option A: env var**

```bash
export CODEX_LB_API_KEY=your-api-key
```

**Option B: auth.json** (for `/login` support)

Add to `~/.pi/agent/auth.json`:

```json
"codex-lb": { "type": "api_key", "key": "your-api-key" }
```

Or run `/login codex-lb` inside pi.

### Base URL / port

The default `baseUrl` is `http://localhost:2455/backend-api`. To change it,
edit `config.json`:

```json
{
  "baseUrl": "http://localhost:2455/backend-api",
  "apiKey": "$CODEX_LB_API_KEY"
}
```

Keep the `/backend-api` suffix — the `openai-codex-responses` transport
appends `/codex/responses` to it.

## Files

| File | Purpose |
|------|---------|
| `index.ts` | Extension entry point |
| `models.json` | Embedded codex model catalog |
| `config.json` | Provider config (baseUrl, apiKey) |
| `package.json` | Package manifest |

## Note on cost tracking

Embedded models carry OpenAI's list prices, so pi's per-request cost meter
reflects OpenAI API rates. codex-lb proxies your ChatGPT subscription, which
isn't billed per token — so these figures are illustrative, not what you're
charged. To zero them out, edit `models.json` to set `cost: { input: 0,
output: 0, cacheRead: 0, cacheWrite: 0 }` per model.