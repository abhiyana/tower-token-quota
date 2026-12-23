# Future Work & Master Multi-Project Roadmap (Post-`tower-token-quota`)

> **Purpose**: A portable, self-contained execution handbook covering everything to build, launch, and monetize **after** completing `tower-token-quota` `v0.1.0` on your personal machine.  
> **Core Strategy**: **100% Rust Systems Craft · Zero Cold-Sales Distribution (GitHub + `Show HN` + `r/rust` + Self-Serve Checkout) · Un-Sherlockable by OpenAI / Anthropic · Strictly One Active Build at a Time.**

---

## 1. Master Portfolio Sequence & Code-Reuse Map

```mermaid
flowchart TD
    P1["Sprint 1 (Weeks 1–2): tower-token-quota v0.1 (crates.io OSS Wedge)"]
    L1["Launch 1: 50-Stream Burst-Leak Benchmark (r/rust + Show HN + TWiR)"]
    P2["Sprint 2 (Weeks 3–6): Multi-Broker Desktop GUI v0.1 (Rust + Tauri v2)"]
    L2["Launch 2: Open-Core GitHub + $49/yr Self-Serve License (First Cash Engine)"]
    IP["Legal Gate: Verify zero employment-contract IP overlap"]
    P3["Sprint 3 (Weeks 7–10): Pingora AI Economic & Deception Edge Shield"]
    L3["Launch 3: Open-Source Docker Sidecar (Inbound Security / Platform Teams)"]
    P4["Optional / Parallel: tokio-events 1.0 + tokio-events-sqlx Outbox"]

    P1 --> L1
    L1 --> P2
    P2 --> L2
    L2 --> IP
    IP -->|"Cleared"| P3
    P1 -->|"Direct crate reuse: units, policy, lease, store, parser"| P3
    P3 --> L3
    P4 -.->|"NATS / CloudEvents / DLQ patterns"| P2
```

### Non-Negotiable Execution Rules
1. **Never work on two repos simultaneously.** Finish and publicly launch each milestone (`v0.1.0` / `v1.0.0`) before scaffolding the next repository.
2. **Every repo gets a 10-second visual proof at the top of `README.md`** (a reproducible benchmark table for crates; an animated GIF + RAM/startup comparison for desktop apps).
3. **Never bundle a multi-GB local LLM inside desktop apps** — keep desktop installers `< 20 MB` and idle RAM `< 90 MB`.

---

## 2. Immediate Post-Code Work: `tower-token-quota` Launch & `v0.2`–`v1.0` Roadmap

### 2.1 `v0.1.0` Zero-Sales Launch Playbook (Days 1–5 After Coding)

Publishing quietly to `crates.io` yields ~200 downloads. Launching with a **reproducible proof** drives organic developer adoption:

1. **Top-of-README Benchmark Table** (generated directly from `cargo run --release --example burst_leak_demo`):
   * Scenario: **50 concurrent SSE agent streams** hitting a tenant with a hard **$1.00** budget + **20 abrupt mid-stream client TCP disconnects**.
   * Compare:
     * **Naive Post-Hoc Limiter**: ~$7.00–$9.00 spent (**600%–800% budget overrun**).
     * **Monolithic `128k` Pre-Reservation**: 0% overrun, but **~85% false `429` starvation** on short chat prompts.
     * **`tower-token-quota` (Progressive Tranche + `Drop` Guard)**: **<= $1.00 spent (0% overrun)**, **0% false `429` starvation**, **100% unused tranche refunded on disconnect**, **`< 500ns`** single-node overhead.
2. **Distribution Channels (No Connections Needed)**:
   * **`r/rust`**: Technical deep-dive post explaining *how* `http_body::Body::poll_frame` handles 75% proactive lookahead tranche top-up and `Drop`-safe cancellation refunds without `Box::pin` overhead.
   * **`Show HN` (Hacker News)**: Link directly to the GitHub repo (Tuesday–Thursday, 8:00–11:00 AM US Eastern), open with a plain, no-hype engineering comment.
   * ***This Week in Rust***: Submit PR to "Crate of the Week / Updates from the Rust Community."
   * **Cross-Repo Synergy**: Open a clean example PR or discussion showing `tower-token-quota` working seamlessly with `axum` and `async-openai`.

### 2.2 `tower-token-quota` `v0.2` -> `v1.0` Follow-Up Backlog

| Version | High-Impact Additions | Why It Matters |
|---|---|---|
| **`v0.2.0`** | • **`tower-token-quota-core` workspace split** (zero Tower/Axum deps)<br>• **Tonic gRPC streaming example**<br>• **`tiktoken` exact pre-flight estimator feature** | Lets **Project #3 (`Pingora`)** depend on `tower-token-quota-core` cleanly without pulling in Tower/Axum. |
| **`v0.3.0`** | • **Built-in `StripeMeterObserver` & `ClickHouseBatchObserver` examples**<br>• **OpenTelemetry `gen_ai.client.token.usage` semantic convention exporter**<br>• **Dynamic `PolicyResolver` backed by Redis/Postgres cache** | Turns the crate into a one-stop enforcement + billing foundation for AI SaaS backends. |
| **`v1.0.0`** | • **`loom` concurrency verification** on `MemoryStore` multi-scope locking<br>• **Stability guarantee** + MSRV policy + automated `cargo-semver-checks` in CI | Unlocks enterprise adoption by teams that avoid `0.x` crates. |

---

## 3. Future Project #2: Cross-Platform Open-Core Multi-Broker Desktop GUI (`Rust + Tauri v2`)

> **Role in Portfolio**: Your **#1 zero-sales self-serve revenue product** + **zero employer IP conflict**.  
> **Working Category**: *"TablePlus / Yaak for Message Brokers & Cloud Queues"*  
> **Target Pricing**: Free Open-Source Core (personal / OSS use) + **$49/year** (or **$79 one-time**) self-serve commercial work license via **Polar.sh** or **LemonSqueezy**.

### 3.1 Verified Market Wedge (Why Competitors Leave This Wide Open)

| Competitor | Supported Brokers | Platform & Tech | Pricing / License | Exact Hole You Exploit |
|---|---|---|---|---|
| **`Streambench`** | Kafka, Redpanda, NATS JetStream | Rust + Tauri v2 (**macOS Apple Silicon ONLY**) | $89 one-time (**Closed-source**) | **Zero Windows/Linux support; NO AWS SQS, NO Redis Streams, NO RabbitMQ; closed-source.** |
| **`QueueExplorer`** | RabbitMQ, Azure Service Bus, ActiveMQ, MSMQ | Legacy cross-platform desktop | $149–$249 perpetual (**Closed-source**) | **NO Kafka, NO AWS SQS, NO NATS, NO Redis Streams.** |
| **`Kafbat` / `AKHQ`** | Kafka only | Self-hosted Docker Web UI | Free OSS | Requires Docker/JVM/browser; single-broker only. |
| **`Redis Insight`** | Redis only | ~800 MB Electron app | Free | Heavy Electron RAM; Redis only. |
| **AWS SQS Console** | AWS SQS only | Slow AWS web browser UI | Free w/ AWS | Only peeks 10 messages at a time; painful DLQ editing/replay. |
| **YOUR APP** | **v0.1: `AWS SQS` + `Kafka/Redpanda` + `NATS JetStream`**<br>**v0.2: `Redis Streams` + `RabbitMQ`** | **Rust + Tauri v2 (`macOS + Windows + Linux`)** | **Open-Core (Free personal / $49/yr commercial)** | **Only lightweight cross-platform native app unifying AWS SQS + Kafka + NATS + Redis + RabbitMQ with 1-click DLQ patch/replay & Safe Screen-Share masking.** |

### 3.2 Architecture Blueprint (Keeping RAM ~60–90 MB Idle & Capped ~150 MB Under Heavy Tail)

```mermaid
flowchart LR
    UI["Tauri v2 Webview UI (Svelte 5 / React + Virtualized 60fps Table)"]
    IPC["Tauri IPC Commands + Bounded Event Stream (Only 40 Visible Rows)"]
    Core["Rust Broker Core (Tokio Multi-Thread)"]
    Adapters["BrokerAdapter Trait: AWS SQS | Kafka (rdkafka) | NATS (async-nats) | Redis | RabbitMQ"]
    Buffer["Bounded Ring Buffer + redb Temp Spill Store (Capped ~150 MB RAM)"]
    Pipeline["Rust Stream Pipeline: Protobuf/Avro Decode -> Safe Screen-Share Mask -> jaq Filter"]
    AI["Optional ✨ Schema-Only Filter Translator (150-byte schema -> BYOK Cloud API or External Ollama)"]

    UI <--> IPC
    IPC <--> Core
    Core <--> Adapters
    Core --> Buffer
    Buffer --> Pipeline
    Pipeline --> IPC
    UI -.->|"Optional (0 MB local model RAM)"| AI
    AI -.->|"Generates verified jaq expression"| Pipeline
```

### 3.3 Core Rust Trait & Standout Features

1. **Unified `BrokerAdapter` Trait (`src-tauri/src/adapters/mod.rs`)**:
   * `connect(&ConnectionProfile) -> Result<Box<dyn BrokerSession>>`
   * `list_topics_or_queues() -> Vec<ChannelSummary>` *(with message count & consumer lag)*
   * `peek_or_tail(channel, cursor, tx: mpsc::Sender<NormalizedMessage>)`
   * `publish(channel, PublishRequest { key, headers, payload, partition_opt })`
   * `replay_dlq(source_dlq, target_channel, rate_limit_per_sec, patch_fn)`
2. **Standout Feature #1 — 1-Click Safe DLQ Inspect, Patch & Rate-Limited Replay**:
   * Inspect why 400 messages failed in an **AWS SQS DLQ** or **Kafka DLQ**, edit a broken JSON field (or apply a `jaq` transform across selected messages), and replay to the main queue at a safe throttled rate (e.g., `50 msgs/sec`) with progress bar and abort button.
3. **Standout Feature #2 — Safe Screen-Share Mode (`🔒`)**:
   * Single toggle in the toolbar runs a zero-alloc Rust masking pass (regex + Shannon entropy) over rendered JSON values to mask `Bearer` JWTs, `sk_live_` / `AKIA` keys, emails, and credit cards *before* IPC sends rows to the UI — protecting engineers debugging production on Zoom/Slack.
4. **Standout Feature #3 — Zero-Bloat Search (`jaq` + Schema Autocomplete + Optional `✨` AI)**:
   * Rust inspects 5 sample messages locally to infer `{ field_name: type }` for instant VS Code-style filter autocomplete.
   * Pure-Rust **`jaq`** executes `.status == "FAILED" and .amount > 500` locally at `200,000+ msgs/sec`.
   * **Never bundle a local LLM**: Optional `✨` button sends **only the ~150-byte empty schema + English query** to the user's Claude/OpenAI/Gemini API key (`0 MB` extra RAM, `~0.3s`), with a settings URL field to point at an existing local `Ollama` (`http://localhost:11434`) for air-gapped teams.
5. **Standout Feature #4 — Secure Local Credential Vault**:
   * Never store Kafka SASL passwords or AWS keys in plaintext JSON; use OS native keychains via the `keyring` crate + native **AWS SSO (`aws-config`)** profile picker.

### 3.4 5-Phase Execution Plan (~3–4 Weeks to `v0.1.0`)

| Phase | Scope | Exit Gate |
|---|---|---|
| **Phase 1: Tauri v2 Shell + `BrokerAdapter` + Ring Buffer** | Tauri v2 + Svelte/React virtualized table + `NormalizedMessage` + bounded `redb`/ring-buffer store | Tailing 100k synthetic messages/sec holds flat `< 150 MB` RAM at 60 FPS |
| **Phase 2: `AWS SQS` (w/ AWS SSO) + `NATS JetStream` Adapters** | Full peek, live poll, publish, queue attributes, **SQS DLQ redrive/patch**, NATS stream/KV/consumer lag | Tested live against LocalStack SQS + local `nats-server -js` |
| **Phase 3: `Kafka / Redpanda` Adapter + Schema Decoding** | `rdkafka` topic/partition browser, consumer group lag & offset reset, live tail, Protobuf/Avro/CloudEvents decoding | Tested against local Redpanda container + Confluent Schema Registry |
| **Phase 4: `jaq` Filter, Safe Screen-Share & Optional `✨` Helper** | Pure-Rust `jaq` engine, schema autocomplete, PII/JWT masker, optional schema-only `✨` translator | Zero-leak test confirming no real message values ever appear in outbound `✨` HTTP request |
| **Phase 5: Cross-Platform CI, License Key & Launch** | GitHub Actions building signed `.dmg` (arm64+x64), `.msi`, `.AppImage`; Polar.sh/LemonSqueezy offline license key verification; 10s README GIF | Launch on **`Show HN`**, **`r/rust`**, **`r/devops`**, **`r/aws`**, **`r/apachekafka`**, **`AlternativeTo`** |

*(v0.2 immediately after launch: add **`Redis Streams`** + **`RabbitMQ`** adapters + multi-broker W3C `traceparent` event stitching.)*

---

## 4. Future Project #3: Pingora AI Economic & Deception Edge Shield (`Rust` Sidecar)

> [!WARNING]
> **Mandatory Pre-Flight Legal Gate**: Before creating this repository or writing code, **verify your employment agreement's IP assignment and non-compete clauses** to ensure zero overlap with any day-job WAF/API-security products. Only proceed on a personal machine once completely clear.

> **Role in Portfolio**: High-prestige **Rust + AI Cybersecurity** open-source flagship that directly reuses `tower-token-quota-core` — attracting inbound platform/security teams without cold sales.

### 4.1 Strategic Positioning (Critical Lessons Baked In)

1. **NEVER market as an "AI Gateway"**: `LiteLLM` (which shipped a Rust gateway beta at ~0.7ms p99), `Bifrost`, `Envoy AI Gateway`, and `kong-rust` own multi-provider routing. Do **not** build 100 model adapters or OpenAI<->Anthropic schema translators.
2. **Position strictly as a Transparent Economic & Deception Edge Sidecar**: Sits transparently *in front of* `vLLM`, `Ollama`, `LiteLLM`, MCP servers, or direct OpenAI/Anthropic endpoints via a single Docker binary (`Pingora 0.9+`).
3. **Strict Response Separation**:
   * **Normal Quota Exhaustion** -> Always return standard **`429 Too Many Requests` + `Retry-After`** (never corrupt legitimate paying customer apps with fake streaming text!).
   * **Confirmed Hostile Trigger (Tripped Canary / Honeypot Abuse)** -> Trigger **Synthetic SSE Tarpit** + **SIEM Alert + Automated Key/Session Revocation**.

### 4.2 Architecture Diagram (`Pingora 0.9+` + `tower-token-quota-core`)

```mermaid
flowchart TD
    In["Inbound Traffic (AI Agent / Client / Attacker)"] --> Pingora["Cloudflare Pingora ProxyHttp (< 1ms edge)"]
    Pingora --> CanaryCheck{"Inbound Request Contains Tripped Canary Token?"}

    CanaryCheck -->|"YES (0% False Positive!)"| Hostile["1. Fire Slack/PagerDuty/SIEM Webhook\n2. Auto-Revoke API Key / Session\n3. Route to Synthetic SSE Tarpit (per-IP FD cap)"]
    CanaryCheck -->|"NO"| Quota["tower-token-quota-core\n(Pre-Flight Progressive Reserve + Redis Cluster Lua)"]

    Quota -->|"Exhausted"| R429["Clean HTTP 429 Too Many Requests + Retry-After"]
    Quota -->|"Lease Granted"| Upstream["Upstream LLM / vLLM / LiteLLM / MCP Server"]

    Upstream --> RespFilter["Pingora response_body_filter"]
    RespFilter --> Meter["Streaming UsageParser + 75% Proactive Top-Up"]
    RespFilter --> Inject["Policy-Driven Schema-Safe Canary Injector\n(RAG text chunks / MCP tool markdown / whitelisted metadata ONLY)"]
    Inject --> Out["Stream to Client + Settle Exact Cost"]
```

### 4.3 The 4 Hardened Engineering Modules

1. **Economic Enforcement Layer (Reused Directly from `tower-token-quota-core`)**:
   * Plugs `units`, `policy`, `lease`, `store` (`Memory`/`Redis`/`Hybrid`), and `parser` (`OpenAI`/`Anthropic`/`Gemini`) directly into Pingora's `request_filter`, `upstream_response_filter`, `response_body_filter`, and `logging` lifecycle hooks.
2. **Schema-Safe Cryptographic Canary Engine (`src/deception/canary.rs`)**:
   * **Never mutates arbitrary strict JSON objects** (avoids breaking `#[serde(deny_unknown_fields)]`, Pydantic `extra="forbid"`, Zod `.strict()`, or OpenAI Structured Outputs).
   * Injects HMAC-signed, session-bound canary tokens (e.g., realistic internal URLs, synthetic API keys, or watermarked document references) strictly into **configurable targets**:
     * Unstructured **RAG context / markdown text chunks**
     * **MCP tool-call text/markdown outputs**
     * Explicitly **whitelisted JSON metadata paths**
   * Tracks issued canary digests in a fast TTL Bloom/DashMap/Redis index; if an agent exfiltrates or replays that canary in any subsequent prompt, tool argument, or header -> **100% deterministic, zero-false-positive detection**.
3. **Connection-Safe Synthetic SSE Tarpit (`src/deception/tarpit.rs`)**:
   * Activated **only** on tripped canaries or explicit honeypot routes.
   * Streams syntactically valid, low-entropy synthetic SSE chunks at a controlled drip rate (respecting AWS ALB / Nginx idle timeouts, e.g., 1 small chunk every 10–15s) at **$0 upstream GPU/OpenAI cost**.
   * Enforces **strict per-IP and global tarpit connection caps** (`max_tarpit_conns_per_ip = 8`, `max_global_tarpit_conns = 2_000`) so attackers cannot weaponize the tarpit into a file-descriptor exhaustion attack against your proxy.
4. **Incident Response & SIEM Webhooks (`src/alerts/mod.rs`)**:
   * Asynchronous non-blocking alert dispatcher pushing structured JSON payloads to **Slack, PagerDuty, Datadog, Splunk HEC**, plus an optional webhook/Redis pubsub command for **automated API-key/session revocation**.

### 4.4 4-Phase Build Plan (~3–4 Weeks to `v0.1.0`)

| Phase | Scope | Verification Gate |
|---|---|---|
| **Phase 1: Pingora Sidecar + `tower-token-quota-core` Wiring** | `ProxyHttp` transparent forwarder for vLLM/OpenAI/Anthropic + two-phase streaming quota enforcement via `response_body_filter` | Reproducible `wrk`/Tokio load test proving `< 1ms` p99 proxy overhead + `0x` burst budget leak |
| **Phase 2: Policy-Driven Schema-Safe Canary Engine** | HMAC session-bound canary generator, RAG/MCP/whitelisted-path injector, inbound tripwire detector | Strict-schema test suite proving Pydantic `extra="forbid"` & `serde(deny_unknown_fields)` clients never crash |
| **Phase 3: Bounded Synthetic SSE Tarpit & Behavioral Burst Guards** | Confirmed-hostile SSE drip generator, strict per-IP FD/connection caps, sequential IDOR / GraphQL depth burst breaker | Stress test opening 5,000 malicious connections proves proxy RAM stays flat and legitimate traffic stays `< 2ms` |
| **Phase 4: SIEM Webhooks, Helm/Docker Packaging & OSS Launch** | Slack/Splunk/PagerDuty webhooks, 1-command `docker compose` demo (vLLM/mock + Shield), `Show HN` + security blog post | Live demo showing autonomous prompt-injection agent tripping canary -> auto-revoked + tarpitted in `< 5ms` |

---

## 5. Parallel / Optional Track: `tokio-events` 1.0 + `tokio-events-sqlx` Outbox

Whenever you want to wrap up `tokio-events`:
1. Complete the existing 7-phase `1.0` blueprint (clean `Event` vs. `WireEvent` split, `ArcSwap` registry, $N$-lane keyed worker pool, durable `redb` writer thread, NATS JetStream pull consumer, live-by-default `SubscriptionHandle`).
2. Add the **`tokio-events-sqlx`** companion crate (`bus.publish_in_tx(&mut pg_tx, event)`) so `Axum + Postgres` services get an atomic transactional outbox + background relay to NATS/Kafka/SQS — solving the real Kubernetes microservice dual-write problem that local `redb` alone does not cover.

---

## 6. Appendix: The "Do Not Build" Graveyard (21 Verified Saturated / Sherlocked Ideas)

Keep this reference handy so you never waste a weekend drifting back into a crowded or Sherlocked trap:

| Category | Rejected Ideas | Exact Reason / Existing Incumbents |
|---|---|---|
| **Sherlocked by OpenAI / Anthropic** | Personal blood-test PDF vault; local legal/office PDF folder analyzer; ad-hoc local `PCAP`/`HAR` AI debugger | **ChatGPT Health** (230M+ weekly users, EHR sync), **Claude Desktop / Cowork** (direct local folder GUI + Enterprise ZDR), **ChatGPT Enterprise** (512 MB Code Interpreter + HIPAA BAA), **Claude Code + `tshark`/`mcp-wireshark`**. |
| **Crowded AI Security & Proxies** | Generic AI gateway/router; MCP firewall; PII redaction proxy; token compressor; `.env` phantom-token proxy; `CLAUDE.md` scanner; prompt-cache diff proxy; vibe-code URL scanner | **`LiteLLM` (incl. Rust beta)**, **`Bifrost`**, **`Envoy AI Gateway`**, **`Portkey`**, **`agentgateway`** (2.6k★ Rust), **`ToolHive`** (2.4k★), **`Headroom`**, **`phantom-secrets-proxy` (`phm_`)**, **`agent-rules-audit`**, **`kvdiff`**, **`Autocache`**, **`vibeappscanner`**. |
| **Crowded Edge / WAF** | HTML PoW anti-AI-crawler proxy; generic SQLi/XSS Pingora WAF | **`Anubis`**, **`Go-away`**, **`Iocaine`**, **`Cap Gate`**, **`prx-waf`**, **`pingora-waf`**, **`PingWAF`**, **`SafeLine`**. |
| **Crowded Rust Data & Desktop** | Post-Snaplet DB subsetter; Rust voice dictation; local OTLP desktop viewer; offline PDF redactor; screen secret blur; video silence cutter; non-tech B2B SaaS | **`Feint`**, **`Datanymizer`**, **`Handy`** (Rust), **`Venator`** (Rust+Tauri), **`BlurData`**, **`CyanFocus`**, **`Recut`**; non-tech B2B requires cold-calling/outbound sales. |

---

## 7. Quick-Start Checklist When You Sit Down on Your Personal Laptop

1. Copy both blueprints onto your personal laptop:
   * `tower_token_quota_architecture_blueprint.md` *(Immediate Build — Weeks 1–2)*
   * `future_work_master_roadmap.md` *(This Master Plan — Weeks 3–12)*
2. Run `cargo new --lib tower-token-quota` and initialize a private/public GitHub repo.
3. Build **Phase 1 through Phase 5** of `tower-token-quota` cleanly, publish `v0.1.0` to `crates.io`, and run the **Step 2.1 Launch Playbook**.
4. Only *after* `tower-token-quota` `v0.1.0` is live, open **Project #2 (Multi-Broker Desktop GUI)** using Section 3 above!
