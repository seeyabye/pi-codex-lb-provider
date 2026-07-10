# pi-codex-lb-provider

A pi extension for [codex-lb](https://github.com/Soju06/codex-lb) with higher compatibility than the default `models.json` entry.

## Features

- **Dynamic model sync (Stale-While-Revalidate)** — Fetches the live model catalog from codex-lb's `/v1/models?client_version=…` endpoint (Codex catalog shape with `models[]`, falling back to OpenAI-compatible `data[]`), merges with the embedded catalog, and hot-swaps at runtime. New upstream models (gpt-5.6-*) appear without editing `models.json`.
- **Patch overlay** — `patch.json` applied on top of the winning model source to ensure consistent `thinkingLevelMap`, `input`, and `cost` curation.
- **Usage footer** — Fetches account/request limits from the dashboard API and renders a status-line footer (`⧗ N/M`) while codex-lb models are active, with optimistic +1 on `agent_start`.
- **Orphaned tool-call repair** — Synthesizes placeholder tool results for assistant tool calls whose matching `tool` result was dropped during context compaction, preventing 400 errors on Responses-style requests.
- **OAuth (API key flow)** — Supports `/login codex-lb` to store the API key in `auth.json`, with env var fallback.

## Installation

Install as a pi package from git (pi clones it to `~/.pi/agent/git/` and adds it to `settings.json` automatically):

```bash
pi install git:github.com/seeyabye/pi-codex-lb-provider
```

This is the recommended method. The extension auto-loads on every pi session. To try it without installing, use `-e`:

```bash
pi -e git:github.com/seeyabye/pi-codex-lb-provider
```

### Updating

After pushing or pulling new commits to the repo, reconcile the managed clone:

```bash
pi update --extensions
```

Or update a single package:

```bash
pi update --extension git:github.com/seeyabye/pi-codex-lb-provider
```

### Removing

```bash
pi remove git:github.com/seeyabye/pi-codex-lb-provider
```

## Configuration

### API key (pick one)

**Option A: env var** (existing codex-lb setup)

```bash
export CODEX_LB_API_KEY=your-api-key
```

**Option B: auth.json** (recommended for `/login` support)

Add to `~/.pi/agent/auth.json`:

```json
"codex-lb": { "type": "api_key", "key": "your-api-key" }
```

Or run `/login codex-lb` inside pi.

### Base URL / port

The default `baseUrl` is `http://localhost:2455/v1`. To change it, edit `config.json`:

```json
{
  "baseUrl": "http://localhost:2455/v1",
  "apiKey": "$CODEX_LB_API_KEY"
}
```

## Files

| File | Purpose |
|------|---------|
| `index.ts` | Extension entry point |
| `models.json` | Embedded fallback catalog (gpt-5.6-*, gpt-5.5, gpt-5.4, gpt-5.4-mini) |
| `patch.json` | Overlay applied to all models (thinkingLevelMap, input, cost) |
| `config.json` | Provider config (baseUrl, api, apiKey, compat) |
| `package.json` | Package manifest |

## How it works

### Model sync

1. **Serve stale immediately**: disk cache (`~/.pi/agent/cache/codex-lb-models.json`) → embedded `models.json` (zero-latency)
2. **Revalidate in background**: live `GET /v1/models?client_version=0.144.0` → merge with embedded → cache → hot-swap via `pi.registerProvider()`
3. **Patch applied** on top of whichever source won

Merge order: `[live | cache | embedded]` → apply `patch.json`

### Usage footer

- On `session_start` and `model_select`, fetches `GET /api/dashboard/overview?timeframe=24h`
- Displays `⧗ active/concurrency` in the status line
- Optimistic +1 on `agent_start` (server has ~2s registration lag), reconciled on `agent_end`

### Orphaned tool-call repair

Context compaction can drop `tool` result messages while keeping the assistant message that issued the tool calls. Responses-style APIs reject requests with orphaned `tool_call` ids. This hook synthesizes placeholder tool results before the request fires.
