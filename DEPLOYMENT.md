# Disabled experimental Cloudflare deployment

Deployed at the user's request on 2026-12-18:

- Worker: `mavrilo-chatgpt-gateway-experimental`
- URL: https://mavrilo-chatgpt-gateway-experimental.nazim27294.workers.dev
- Cloudflare version: `b6b30895-110b-4388-8e33-a63789a3c95a`
- Application source: `66d8d2d968f9b6ce31ee7ed78763c7e139cb8841`
- Deployment config: `workers_dev=true`, `preview_urls=false`.
- `UPSTREAM_AUTHORIZED=false`, `ZERO_EXTERNAL_AI_SPEND=true`.
- No provider connection, identity, KV binding, or gateway secret configured.
- No custom domain, DNS record, Mavrilo router, VPS production service, or paid
  subscription was changed. No AI credits were purchased.

Authentication used Cloudflare's native device flow. The first token lacked the
specific Workers Scripts scope and deployment was rejected before upload. The
user approved the corrected `workers_scripts:write` request; deployment then
succeeded. No Cloudflare token is stored in this repository.

The existing 673 tests and typecheck passed on Windows and the isolated Linux VPS
checkout. After the deployment configuration change, Wrangler dry-run build and
actual minified deployment both succeeded. Deployed bundle: 94.39 KiB, gzip
32.92 KiB; startup time reported by Cloudflare: 1 ms.

## Live HTTP verification

| Request | Observed status | Observed behavior |
| --- | --- | --- |
| `GET /` | 200 | Experimental service identification |
| `GET /health` | 200 | `status=ok`, `upstreamAuthorized=false` |
| `GET /healthz` | 200 | `status=ok` |
| `GET /v1/models` | 503 | `gateway_disabled` |
| `POST /v1/chat/completions` | 503 | `gateway_disabled`; no upstream inference |
| `POST /v1/images/generations` | 503 | Blocked by gateway middleware; image generation remains unimplemented |

All requests above were verified from Windows. `GET /health` and `GET /v1/models`
were also verified from `ssh mavrilo-vps`, returning 200 and 503 respectively.
POST bodies used a smoke-check prompt; middleware rejected them before provider
access. These are real HTTP deployment checks, not real AI generation results.

The Worker is reachable, but AI functionality is intentionally unavailable.
Deployment does not establish Free-account eligibility, unlimited use, provider
authorization, account sign-in, real text generation, image generation, or
conversation continuity. [FORK_STATUS.md](./FORK_STATUS.md) records remaining
requirements. Keep inference disabled until those requirements are satisfied.

Rollback: remove the experimental Worker or set `workers_dev=false` and redeploy.
Keep `UPSTREAM_AUTHORIZED=false`. Do not restore identity rotation or reset
allowance state. Mavrilo production needs no rollback because it was untouched.
