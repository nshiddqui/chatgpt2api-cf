# Mavrilo experimental fork status

Upstream: `6Kmfi6HP/chatgpt2api-cf`, commit
`31c45611c05c868c99528310eab4e877e5e8124b`.

This document supersedes the inherited README deployment instructions and
capability claims. This is a code hardening change, not a successful account
connectivity POC. A subsequent user-authorized Cloudflare deployment publishes
only the disabled experimental Worker; see [DEPLOYMENT.md](./DEPLOYMENT.md).
No live provider inference was performed.
Mavrilo production, its dashboard, and the existing native POC harnesses are unchanged.

## What changed

- Gateway secrets are mandatory. Missing configuration returns 503; incorrect
  credentials return 401. A gateway secret is not a provider API key.
- Upstream routes require `UPSTREAM_AUTHORIZED=true` and
  `ZERO_EXTERNAL_AI_SPEND=true`. Authorization is false in committed config.
  These flags are operator attestations, not proof of provider permission or pricing.
- A persistent KV binding and a stable, previously authorized `DEVICE_ID` are
  required. No UUID provisioning, pool rotation, replacement after errors,
  geographic placement override, or retries on alternate identities remain.
- One generation attempt per request. Refusals, empty tool replies, upload errors,
  and empty conduit tokens do not trigger additional inference.
- HTTP 401/403 remain blocked pending authorization review. HTTP 429 resumes on
  the same identity only when an explicit positive upstream Retry-After expires.
  Unknown resets and model-limit/downgrade signals remain blocked. Retry-After is
  returned to callers. Refreshing a sentinel does not reset allowance counters.
- The default local ceiling is ten reserved generation attempts, including
  failures. This is a conservative local guard, not a measured provider limit.
  It never automatically resets or upgrades an account.
- Legacy multiple-identity state, a changed identity, missing persistence, or
  malformed allowance state fails closed. Do not delete state or change identity
  to regain capacity. Existing sticky restrictions take precedence over later errors.
- Model discovery uses the same identity, persists access restrictions, and
  propagates errors instead of inventing an `auto` fallback catalog.
- Public health routes never call the provider or reveal stored identity state.
- Removed the upstream author's KV namespace and public Workers preview URLs.

## Connection methods and capabilities

| Method | Status in this fork | Authorization or remaining requirement |
| --- | --- | --- |
| Anonymous Android `backend-anon` transport inherited from upstream | Present, disabled; no live validation | Establish provider permission for this automated hosted use, availability, and applicable free limits before any controlled test |
| Signed-in ChatGPT Free account | Unsupported here; no account sign-in adapter | A supported, authorized account transport is still needed; anonymous responses cannot validate account eligibility |
| ChatGPT Plus/Pro | Not tested; no purchases or upgrades | Paid testing would not satisfy the Free requirement |
| Claude Free / Claude Code | Not implemented by this repository | Native authentication and product eligibility must be verified separately using the retained POC; this fork supplies neither |
| Text generation | Existing transport code retained; not live verified | Authorized Linux staging test with actual provider responses still required |
| Conversation continuation | Client-supplied message history is replayed into a new upstream conversation | No persistent provider conversation identity or proof of real continuity; use isolated workspace memory in Mavrilo's existing mechanism |
| Image input/understanding | Inherited attachment upload path; not live verified | Input uploads are not image generation |
| Image generation/output storage | Unsupported; no image-generation endpoint | Cannot satisfy the real image-generation milestone with this fork |

Unlimited use is not established. Storing business memory in workspace files or
PostgreSQL reduces lost context; each submitted prompt still invokes provider
inference and consumes whatever allowance applies. This fork contains no paid
API integration or automatic fallback to paid providers.

## Security and production blockers

Workers KV is eventually consistent. The in-process mutex serializes reservations
within one DeviceManager only. Multiple Worker instances or concurrent managers
can read stale counters/restrictions, lose writes, and exceed a local ceiling.
The tests do not establish distributed quota correctness. Do not enable this as
a multi-customer inference service. Resolving this production blocker would
need an approved serialization strategy; no additional infrastructure was added.

Streaming can deliver partial output before a late provider limit trailer arrives.
The gateway then emits an explicit SSE error and blocks the identity. Already
sent tokens cannot be retracted. A non-stream response fails with 429 if the
limit is detected before HTTP commitment; after the existing heartbeat commit,
the JSON body contains an error although HTTP status has already become 200.
Clients must treat these error bodies/events as failures.

The inherited transport imitates an Android client and uses an undocumented
anonymous endpoint. Technical reachability does not establish authorization for
automated hosted customer inference. No provider commercial authorization was
provided or established in this work. No upstream license grant was found at the
pinned revision; public forking does not establish redistribution or commercial
deployment rights. Resolve these questions before deployment.

No private provider credentials were extracted. No paid account upgrade, API
credit purchase, Mavrilo production change, or provider limit probing occurred.
Cloudflare deployment used its native OAuth device authorization flow.

## Reproduce local checks

Use Node 24 and the pinned pnpm version from package.json:

```sh
npx --yes pnpm@10.34.10 install --frozen-lockfile
npx --yes pnpm@10.34.10 test
npx --yes pnpm@10.34.10 typecheck
npx --yes pnpm@10.34.10 build
```

`build` runs `wrangler deploy --dry-run --outdir dist`; it bundles locally and
does not publish a Worker. No Cloudflare or provider credentials are needed.
Committed configuration exposes the Worker health URL, leaves upstream disabled, omits a KV binding and
identity, and contains no gateway secret.

Validation on Windows/Node 24: 673 unit/regression tests passed, typecheck passed,
and Wrangler dry-run bundle passed. Tests use injected local responses; these
are not real generation, authentication, image, quota-reset, or Free-account
results. Fifteen obsolete tests expecting automatic retries/rotation were replaced
by stop-on-limit and one-attempt regression coverage; unrelated tests were retained.

Linux verification on `ssh mavrilo-vps`, isolated directory
`/tmp/mavrilo-chatgpt2api-review.aVCfUk/repo`, source revision
`66d8d2d968f9b6ce31ee7ed78763c7e139cb8841`:

| Check | Observed result |
| --- | --- |
| Initial Node 20 run before compatibility fix | 598 passed, 75 failed; upstream used unsupported `Promise.withResolvers` |
| Node 20.20.2 tests after compatible deferred helper | 673 passed, 0 failed |
| Node 20.20.2 typecheck | Passed |
| Node 20.20.2 Wrangler build | Rejected by Wrangler's Node 22 minimum |
| Isolated Node 24.24.0 Wrangler 4.128.0 dry-run build | Passed; 210.49 KiB bundle, 51.56 KiB gzip; no deployment |
| Actual Free-account authentication, text, image, and continuity | Not run; not established by these tests |

The build used an npm-cached Node toolchain, not a system runtime upgrade:

```sh
npx --yes --package=node@24.24.0 -c 'node node_modules/wrangler/bin/wrangler.js deploy --dry-run --outdir dist'
```

`ZERO_EXTERNAL_AI_SPEND=true`, `AI_ALLOW_PAID=false`, and
`UPSTREAM_AUTHORIZED=false` were set during Linux checks. No production app
directory, running service, Cloudflare deployment, provider account, or AI
subscription was changed.

## Rollout and rollback

1. Keep this branch isolated; do not connect it to Mavrilo's production router.
2. Resolve provider authorization, source licensing, supported Free-account
   authentication, and distributed quota enforcement before enabling anything.
3. Use a dedicated Linux staging environment and dedicated authorized Free users.
   Verify text and conversation continuity with actual responses. Record provider
   limits and reset evidence without exhausting allowances through identity changes.
   Report image generation as unsupported unless a separately authorized method
   is genuinely implemented and tested. Do not substitute paid/API-key tests.
4. Only after these gates pass, review a concrete deployment configuration with
   owned bindings, gateway secrets, identity, monitoring, and a bounded test scope.
5. Rollback: set `UPSTREAM_AUTHORIZED=false` and remove gateway routing; keep
   stored identity and restriction state. Never roll back to the old rotation
   behavior or erase counters to restore capacity. No production rollback is
   needed for Mavrilo because its production services remain unchanged.
