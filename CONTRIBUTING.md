# Contributing to `tower-token-quota`

## Commit Message Policy

This repository follows **Conventional Commits** with optional scopes:

```text
<type>(<scope>): <imperative summary>

[optional body explaining why]

[optional footer(s), e.g. BREAKING CHANGE: ...]
```

### Allowed Types

| Type | When to use |
|---|---|
| `feat` | New public capability or behavior |
| `fix` | Bug fix or correctness/safety fix |
| `perf` | Performance or allocation improvement |
| `refactor` | Internal restructuring with no behavior change |
| `test` | Adding or updating unit, property, or integration tests |
| `bench` | Adding or updating Criterion / load benchmarks |
| `docs` | Documentation, README, blueprints, or rustdoc updates |
| `build` | Cargo.toml, feature flags, MSRV, or dependency updates |
| `ci` | GitHub Actions or automation workflows |
| `chore` | Maintenance, scaffolding, tooling, or formatting |
| `style` | Code style / `rustfmt` / Clippy cleanup without logic changes |
| `revert` | Reverting a previous commit |

### Recommended Scopes

Use the primary module or area touched (optional for repo-wide commits):

- Core & storage: `units`, `policy`, `lease`, `store`, `memory`, `redis`, `hybrid`
- Streaming & parsing: `parser`, `openai`, `anthropic`, `gemini`, `estimator`, `body`
- Middleware & telemetry: `tower`, `observer`
- Packaging & verification: `examples`, `benches`, `deps`, `docs`, `ci`

### Subject Rules

1. Use **imperative, present tense** (`add`, `fix`, `prevent` — not `added`, `fixes`).
2. Start the summary with a **lowercase** letter and **omit the trailing period**.
3. Keep the header line **<= 72 characters**.
4. Mark breaking API changes with `!` before `:` (e.g. `feat(store)!: ...`) and/or a `BREAKING CHANGE:` footer.

### Examples

```text
chore: scaffold tower-token-quota crate and architecture blueprints
feat(units): add NanoUsd QuotaUnits and 5-bucket ModelPricing math
feat(memory): add deadlock-free multi-scope reservation and settle
test(parser): add byte-boundary proptest for OpenAI and Anthropic SSE
perf(body): avoid Box::pin on synchronous tranche top-up fast path
fix(lease): refund unused reservation on mid-stream client disconnect
```

### Local Hook Setup

Enable the repository's lightweight `commit-msg` validator (POSIX `sh`, no extra runtimes required):

```bash
git config core.hooksPath .githooks
```
