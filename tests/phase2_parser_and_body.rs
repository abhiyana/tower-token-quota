use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use proptest::prelude::*;
use tokio::sync::oneshot;

use tower_token_quota::parser::estimator::{extract_request_metadata, inject_openai_include_usage};
use tower_token_quota::store::BoxFuture;
use tower_token_quota::{
    AnthropicParser, BudgetLedgerSpec, GeminiParser, Grant, LeaseGuard, LeaseId, MemoryStore,
    MeteredBody, MeteredBodyConfig, MeteredBodyError, MidStreamAction, ModelPricing, OpenAiParser,
    QuotaError, QuotaObserver, QuotaPolicy, QuotaStore, QuotaUnits, Rejection, ScopeKey,
    ScopedPolicy, SettleEvent, TerminationReason, TokenUsage, UsageParser,
};

// ---------------------------------------------------------------------------
// Realistic Provider SSE Payloads (including multi-byte UTF-8 emojis & escapes)
// ---------------------------------------------------------------------------

const OPENAI_CHAT_SSE: &[u8] = concat!(
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Hello 🚀 \"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"world \\\"quoted\\\"!\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking step\"}}]}\n\n",
    "data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":250,\"total_tokens\":1250,\"prompt_tokens_details\":{\"cached_tokens\":600},\"completion_tokens_details\":{\"reasoning_tokens\":50}}}\n\n",
    "data: [DONE]\n\n",
).as_bytes();

const OPENAI_RESPONSES_SSE: &[u8] = concat!(
    "event: response.output_text.delta\n",
    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Streaming response text!\"}\n\n",
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":500,\"input_tokens_details\":{\"cached_tokens\":200},\"output_tokens\":120,\"output_tokens_details\":{\"reasoning_tokens\":20}}}}\n\n",
).as_bytes();

const ANTHROPIC_SSE: &[u8] = concat!(
    "event: message_start\n",
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":400,\"cache_creation_input_tokens\":150,\"cache_read_input_tokens\":300,\"output_tokens\":1}}}\n\n",
    "event: content_block_delta\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Anthropic streaming 🚀 output\"}}\n\n",
    "event: message_delta\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":88}}\n\n",
    "event: message_stop\n",
    "data: {\"type\":\"message_stop\"}\n\n",
).as_bytes();

const GEMINI_SSE: &[u8] = concat!(
    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Gemini chunk 1 \"}]}}]}\r\n\r\n",
    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"and chunk 2! 🌟\"}]}}],\"usageMetadata\":{\"promptTokenCount\":900,\"cachedContentTokenCount\":500,\"candidatesTokenCount\":70,\"thoughtsTokenCount\":30}}\r\n\r\n",
).as_bytes();

// ---------------------------------------------------------------------------
// Test Helpers
// ---------------------------------------------------------------------------

struct ChunkListBody {
    chunks: VecDeque<Bytes>,
}

impl ChunkListBody {
    fn new(chunks: Vec<Bytes>) -> Self {
        Self {
            chunks: chunks.into(),
        }
    }
}

impl Body for ChunkListBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.chunks.pop_front() {
            Some(b) => Poll::Ready(Some(Ok(Frame::data(b)))),
            None => Poll::Ready(None),
        }
    }
}

#[derive(Default)]
struct RecordingObserver {
    settled: Mutex<Vec<(QuotaUnits, QuotaUnits, TokenUsage, TerminationReason)>>,
    rejections: AtomicUsize,
}

impl QuotaObserver for RecordingObserver {
    fn on_settle(&self, event: &SettleEvent<'_>) {
        self.settled.lock().unwrap().push((
            event.reserved,
            event.actual_cost,
            event.usage,
            event.reason,
        ));
    }

    fn on_reject(&self, _scopes: &[ScopeKey], _rejection: &Rejection) {
        self.rejections.fetch_add(1, Ordering::SeqCst);
    }
}

fn feed_with_splits(
    mut parser: Box<dyn UsageParser>,
    payload: &[u8],
    chunk_sizes: &[usize],
) -> (Option<TokenUsage>, u64) {
    let mut offset = 0usize;
    let mut idx = 0usize;
    while offset < payload.len() {
        let size = chunk_sizes.get(idx).copied().unwrap_or(1).max(1);
        let end = (offset + size).min(payload.len());
        parser.on_chunk(&payload[offset..end]);
        offset = end;
        idx = (idx + 1) % chunk_sizes.len().max(1);
    }
    let usage = parser.finish();
    let live = parser.live_estimated_output_tokens();
    (usage, live)
}

// ---------------------------------------------------------------------------
// 1. Byte-boundary & proptest split-chunk SSE parsing for OpenAI, Anthropic, Gemini
// ---------------------------------------------------------------------------

#[test]
fn sse_parsers_exact_on_one_byte_chunks_and_every_single_split_point() {
    let expected_openai_chat = TokenUsage {
        uncached_input_tokens: 400,
        cache_read_tokens: 600,
        cache_write_tokens: 0,
        output_tokens: 200,
        reasoning_tokens: 50,
    };
    let expected_openai_resp = TokenUsage {
        uncached_input_tokens: 300,
        cache_read_tokens: 200,
        cache_write_tokens: 0,
        output_tokens: 100,
        reasoning_tokens: 20,
    };
    let expected_anthropic = TokenUsage {
        uncached_input_tokens: 400,
        cache_read_tokens: 300,
        cache_write_tokens: 150,
        output_tokens: 88,
        reasoning_tokens: 0,
    };
    let expected_gemini = TokenUsage {
        uncached_input_tokens: 400,
        cache_read_tokens: 500,
        cache_write_tokens: 0,
        output_tokens: 70,
        reasoning_tokens: 30,
    };

    // 1-byte chunk stress across all 4 wire formats.
    assert_eq!(
        feed_with_splits(Box::new(OpenAiParser::new()), OPENAI_CHAT_SSE, &[1]).0,
        Some(expected_openai_chat)
    );
    assert_eq!(
        feed_with_splits(Box::new(OpenAiParser::new()), OPENAI_RESPONSES_SSE, &[1]).0,
        Some(expected_openai_resp)
    );
    assert_eq!(
        feed_with_splits(Box::new(AnthropicParser::new()), ANTHROPIC_SSE, &[1]).0,
        Some(expected_anthropic)
    );
    assert_eq!(
        feed_with_splits(Box::new(GeminiParser::new()), GEMINI_SSE, &[1]).0,
        Some(expected_gemini)
    );

    // Exhaustive single-split test at EVERY byte index for all 4 payloads.
    for split_at in 1..OPENAI_CHAT_SSE.len() {
        let mut p = OpenAiParser::new();
        p.on_chunk(&OPENAI_CHAT_SSE[..split_at]);
        p.on_chunk(&OPENAI_CHAT_SSE[split_at..]);
        assert_eq!(p.finish(), Some(expected_openai_chat));
    }
    for split_at in 1..ANTHROPIC_SSE.len() {
        let mut p = AnthropicParser::new();
        p.on_chunk(&ANTHROPIC_SSE[..split_at]);
        p.on_chunk(&ANTHROPIC_SSE[split_at..]);
        assert_eq!(p.finish(), Some(expected_anthropic));
    }
    for split_at in 1..GEMINI_SSE.len() {
        let mut p = GeminiParser::new();
        p.on_chunk(&GEMINI_SSE[..split_at]);
        p.on_chunk(&GEMINI_SSE[split_at..]);
        assert_eq!(p.finish(), Some(expected_gemini));
    }
}

proptest! {
    #[test]
    fn proptest_random_chunk_boundaries_preserve_exact_provider_usage(
        chunk_sizes in prop::collection::vec(1usize..=64, 1..40),
    ) {
        let expected_oai = feed_with_splits(Box::new(OpenAiParser::new()), OPENAI_CHAT_SSE, &[OPENAI_CHAT_SSE.len()]);
        let actual_oai = feed_with_splits(Box::new(OpenAiParser::new()), OPENAI_CHAT_SSE, &chunk_sizes);
        prop_assert_eq!(actual_oai, expected_oai);

        let expected_ant = feed_with_splits(Box::new(AnthropicParser::new()), ANTHROPIC_SSE, &[ANTHROPIC_SSE.len()]);
        let actual_ant = feed_with_splits(Box::new(AnthropicParser::new()), ANTHROPIC_SSE, &chunk_sizes);
        prop_assert_eq!(actual_ant, expected_ant);

        let expected_gem = feed_with_splits(Box::new(GeminiParser::new()), GEMINI_SSE, &[GEMINI_SSE.len()]);
        let actual_gem = feed_with_splits(Box::new(GeminiParser::new()), GEMINI_SSE, &chunk_sizes);
        prop_assert_eq!(actual_gem, expected_gem);
    }
}

// ---------------------------------------------------------------------------
// 2. Omitted `include_usage` exploit test (never bills 0!)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn omitted_usage_frame_bills_live_delta_not_zero() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_exploit", "user:1");
    let limit = QuotaUnits::from_tokens(10_000);
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit)),
    )]);

    let pre_flight_input = 100u64;
    let initial_tranche = 500u64;
    let initial_reserve = QuotaUnits::from_tokens(pre_flight_input + initial_tranche);
    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, initial_reserve)
        .unwrap()
        .unwrap();

    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        Some(observer.clone()),
        scopes,
        initial_reserve,
    );

    // 40 chunks * 40 bytes each = 1,600 content bytes -> 400 estimated output tokens, NO usage frame!
    let mut chunks = Vec::new();
    let payload_text = "a".repeat(40);
    for _ in 0..40 {
        chunks.push(Bytes::from(format!(
            "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{payload_text}\"}}}}]}}\n\n"
        )));
    }
    chunks.push(Bytes::from_static(b"data: [DONE]\n\n"));

    let metered = MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(
            ModelPricing::RAW_TOKENS,
            pre_flight_input,
            initial_tranche,
            initial_tranche,
        ),
    );

    let collected = metered.collect().await.unwrap().to_bytes();
    assert!(!collected.is_empty());

    // Must settle as CompletedEstimated with 100 input + 400 output = 500 tokens (NOT 0!).
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(store.remaining_budget(&scope), Some(10_000 - 500));

    let settled = observer.settled.lock().unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].1, QuotaUnits::from_tokens(500));
    assert_eq!(settled[0].2.uncached_input_tokens, 100);
    assert_eq!(settled[0].2.output_tokens, 400);
    assert_eq!(settled[0].3, TerminationReason::CompletedEstimated);
}

// ---------------------------------------------------------------------------
// 3. Mid-stream client disconnect bills partial output and refunds remainder
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mid_stream_client_drop_bills_partial_usage_and_refunds_unused() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_cancel", "user:9");
    let limit = QuotaUnits::from_tokens(10_000);
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit)),
    )]);

    // Reserve 200 input + 4_000 initial output tranche = 4_200 tokens.
    let pre_flight_input = 200u64;
    let initial_tranche = 4_000u64;
    let initial_reserve = QuotaUnits::from_tokens(pre_flight_input + initial_tranche);
    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, initial_reserve)
        .unwrap()
        .unwrap();

    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        Some(observer.clone()),
        scopes,
        initial_reserve,
    );

    // 40 chunks of 400 bytes each (= 100 tokens/chunk, 4_000 total). Client drops after 5 chunks (500 tokens)!
    let chunk_text = "x".repeat(400);
    let chunks: Vec<Bytes> = (0..40)
        .map(|_| {
            Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
            ))
        })
        .collect();

    let mut metered = Box::pin(MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(
            ModelPricing::RAW_TOKENS,
            pre_flight_input,
            initial_tranche,
            1_000,
        ),
    ));

    // Read only 5 frames (500 output tokens) and then drop the body (simulating TCP FIN/RST).
    for _ in 0..5 {
        let frame = metered.frame().await.unwrap().unwrap();
        assert!(frame.data_ref().is_some());
    }
    drop(metered);

    // Must charge 200 input + 500 output = 700 tokens, refunding 3_500 tokens!
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(store.remaining_budget(&scope), Some(10_000 - 700));

    let settled = observer.settled.lock().unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].0, QuotaUnits::from_tokens(4_200));
    assert_eq!(settled[0].1, QuotaUnits::from_tokens(700));
    assert_eq!(settled[0].3, TerminationReason::ClientCancelled);
}

// ---------------------------------------------------------------------------
// 4. 75% proactive lookahead tranche top-up + InjectSseErrorAndClose + AbortStream + Overdraft
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proactive_75_percent_top_up_and_inject_sse_error_cutoff() {
    let store = Arc::new(MemoryStore::new());
    let observer = Arc::new(RecordingObserver::default());
    let scope = ScopeKey::tenant_scoped("org_tranche", "user:1");

    // Hard budget of 250 tokens total:
    // Pre-flight reserves 50 input + 100 tranche_1 = 150 (100 remaining).
    // At 75% of tranche_1 (75 output tokens), proactively tops up tranche_2 (+100 -> 0 remaining).
    // At 75% of tranche_2 (150 output tokens), top-up for tranche_3 (+100) is REJECTED!
    // Tokens 150..200 are ALREADY paid so they continue streaming; at >200 output tokens,
    // InjectSseErrorAndClose emits the SSE quota_exceeded frame and closes cleanly.
    let limit = QuotaUnits::from_tokens(250);
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(limit)),
    )]);

    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, QuotaUnits::from_tokens(150))
        .unwrap()
        .unwrap();
    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        Some(observer.clone()),
        scopes,
        QuotaUnits::from_tokens(150),
    );

    // 10 chunks * 100 bytes (= 25 tokens/chunk, 250 output tokens total if not cut off).
    let chunk_text = "w".repeat(100);
    let chunks: Vec<Bytes> = (0..10)
        .map(|_| {
            Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
            ))
        })
        .collect();

    let metered = MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(ModelPricing::RAW_TOKENS, 50, 100, 100)
            .with_mid_stream_action(MidStreamAction::InjectSseErrorAndClose),
    );

    let full_bytes = metered.collect().await.unwrap().to_bytes();
    let full_str = String::from_utf8(full_bytes.to_vec()).unwrap();

    assert!(
        full_str.contains("event: error") && full_str.contains("quota_exceeded"),
        "expected injected SSE quota_exceeded error frame, got: {full_str}"
    );
    assert!(full_str.ends_with("data: [DONE]\n\n"));
    assert_eq!(store.active_lease_count(), 0);
    assert_eq!(observer.rejections.load(Ordering::SeqCst), 1);

    let settled = observer.settled.lock().unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].0, QuotaUnits::from_tokens(250)); // 150 initial + 100 top-up
    assert_eq!(settled[0].3, TerminationReason::QuotaCutOff);
}

#[tokio::test]
async fn mid_stream_abort_action_returns_quota_cutoff_error() {
    let store = Arc::new(MemoryStore::new());
    let scope = ScopeKey::tenant_scoped("org_abort", "user:1");
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(100))),
    )]);

    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, QuotaUnits::from_tokens(100))
        .unwrap()
        .unwrap();
    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        None,
        scopes,
        QuotaUnits::from_tokens(100),
    );

    // 10 chunks * 80 bytes (= 20 tokens/chunk, 200 output tokens > 100 paid).
    let chunk_text = "z".repeat(80);
    let chunks: Vec<Bytes> = (0..10)
        .map(|_| {
            Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
            ))
        })
        .collect();

    let metered = MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(ModelPricing::RAW_TOKENS, 0, 100, 100)
            .with_mid_stream_action(MidStreamAction::AbortStream),
    );

    let err = metered.collect().await.unwrap_err();
    assert!(matches!(
        err,
        MeteredBodyError::Quota(QuotaError::QuotaCutOff(_))
    ));
    assert_eq!(store.active_lease_count(), 0);
}

#[tokio::test]
async fn allow_finish_with_overdraft_debits_negative_balance() {
    let store = Arc::new(MemoryStore::new());
    let scope = ScopeKey::tenant_scoped("org_od", "user:1");
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(100))),
    )]);

    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, QuotaUnits::from_tokens(100))
        .unwrap()
        .unwrap();
    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        None,
        scopes,
        QuotaUnits::from_tokens(100),
    );

    // Stream emits 140 tokens (40 tokens overdraft, well within max_overdraft=100).
    let chunk_text = "o".repeat(80); // 20 tokens per chunk
    let chunks: Vec<Bytes> = (0..7)
        .map(|_| {
            Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
            ))
        })
        .collect();

    let metered = MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(ModelPricing::RAW_TOKENS, 0, 100, 100).with_mid_stream_action(
            MidStreamAction::AllowFinishWithOverdraft {
                max_overdraft: QuotaUnits::from_tokens(100),
            },
        ),
    );

    let bytes = metered.collect().await.unwrap().to_bytes();
    assert!(!String::from_utf8_lossy(&bytes).contains("quota_exceeded"));
    // Balance debited to -40 for next request!
    assert_eq!(store.remaining_budget(&scope), Some(-40));
    assert_eq!(store.active_lease_count(), 0);
}

// ---------------------------------------------------------------------------
// 5. Async store 75% proactive lookahead streams 75%..100% without stalling!
// ---------------------------------------------------------------------------

struct DelayedAsyncTopUpStore {
    inner: MemoryStore,
    top_up_gate: Mutex<Option<oneshot::Receiver<()>>>,
    top_up_calls: AtomicUsize,
}

impl QuotaStore for DelayedAsyncTopUpStore {
    fn try_reserve_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        self.inner.try_reserve_sync(lease_id, scopes, amount)
    }

    // Force async path for top-ups!
    fn try_top_up_sync(
        &self,
        _lease_id: LeaseId,
        _scopes: &[ScopedPolicy],
        _extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        None
    }

    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    ) {
        self.inner
            .settle_nonblocking(lease_id, scopes, total_reserved, actual_used);
    }

    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>> {
        self.inner.reserve_async(lease_id, scopes, amount)
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        self.top_up_calls.fetch_add(1, Ordering::SeqCst);
        let rx = self.top_up_gate.lock().unwrap().take();
        let res = self
            .inner
            .try_top_up_sync(lease_id, &scopes, extra)
            .unwrap();
        Box::pin(async move {
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            Ok(res)
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        self.inner.flush()
    }
}

#[tokio::test]
async fn async_75_percent_lookahead_forwards_remaining_25_percent_without_blocking() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let store = Arc::new(DelayedAsyncTopUpStore {
        inner: MemoryStore::new(),
        top_up_gate: Mutex::new(Some(gate_rx)),
        top_up_calls: AtomicUsize::new(0),
    });

    let scope = ScopeKey::tenant_scoped("org_async", "user:1");
    let scopes: Arc<[ScopedPolicy]> = Arc::from([ScopedPolicy::new(
        scope.clone(),
        QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(QuotaUnits::from_tokens(1_000))),
    )]);

    let lease_id = LeaseId::next();
    store
        .try_reserve_sync(lease_id, &scopes, QuotaUnits::from_tokens(100))
        .unwrap()
        .unwrap();
    let lease = LeaseGuard::new(
        lease_id,
        store.clone(),
        None,
        scopes,
        QuotaUnits::from_tokens(100),
    );

    // 6 chunks * 100 bytes (= 25 tokens/chunk):
    // Chunk 1: 25 tok | Chunk 2: 50 tok | Chunk 3: 75 tok (triggers async top-up at 75%!)
    // Chunk 4: 100 tok (MUST still stream while top-up is pending!)
    // Chunk 5: would be 125 tok -> parks at 100% until gate_tx releases!
    let chunk_text = "a".repeat(100);
    let chunks: Vec<Bytes> = (0..6)
        .map(|_| {
            Bytes::from(format!(
                "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{chunk_text}\"}}}}]}}\n\n"
            ))
        })
        .collect();

    let mut metered = Box::pin(MeteredBody::new(
        ChunkListBody::new(chunks),
        lease,
        Box::new(OpenAiParser::new()),
        MeteredBodyConfig::new(ModelPricing::RAW_TOKENS, 0, 100, 100),
    ));

    // Chunks 1..=3 arrive (75 tokens -> launches in-flight async top-up).
    for _ in 0..3 {
        assert!(metered.frame().await.unwrap().is_ok());
    }
    assert_eq!(store.top_up_calls.load(Ordering::SeqCst), 1);

    // Chunk 4 (tokens 75..=100) MUST still arrive immediately even though gate_tx hasn't fired!
    let chunk4 = tokio::time::timeout(std::time::Duration::from_millis(50), metered.frame())
        .await
        .expect("already-paid 75%..100% frame must not stall on in-flight top-up")
        .unwrap()
        .unwrap();
    assert!(chunk4.data_ref().is_some());

    // Now at 100% (100 tokens), chunk 5 must park until gate_tx resolves the async top-up.
    let parked = tokio::time::timeout(std::time::Duration::from_millis(30), metered.frame()).await;
    assert!(
        parked.is_err(),
        "chunk 5 should park at 100% ceiling while top-up is pending"
    );

    // Release top-up gate -> remaining chunks 5 & 6 complete cleanly!
    gate_tx.send(()).unwrap();
    assert!(metered.frame().await.unwrap().is_ok());
    assert!(metered.frame().await.unwrap().is_ok());
    assert!(metered.frame().await.is_none());

    assert_eq!(store.inner.active_lease_count(), 0);
    assert_eq!(store.inner.remaining_budget(&scope), Some(1_000 - 150));
}

// ---------------------------------------------------------------------------
// 6. Oversized SSE line DoS guard & JSON request metadata / include_usage injection
// ---------------------------------------------------------------------------

#[test]
fn oversized_sse_line_does_not_oom_and_still_bills_bytes() {
    let mut parser = OpenAiParser::new();
    // 100 KiB single line without newline (> 64 KiB cap).
    let giant = vec![b'A'; 100 * 1024];
    parser.on_chunk(&giant);
    parser.on_chunk(b"\n");
    // Followed by a normal valid usage frame -> parser recovers cleanly!
    parser.on_chunk(b"data: {\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":20}}\n\n");
    let usage = parser.finish().unwrap();
    assert_eq!(usage.uncached_input_tokens, 10);
    assert_eq!(usage.output_tokens, 20);

    // Without a usage frame, oversized bytes still contribute to live fallback estimate!
    let mut parser2 = OpenAiParser::new();
    parser2.on_chunk(&giant);
    parser2.on_chunk(b"\n");
    assert!(parser2.live_estimated_output_tokens() >= (100 * 1024) / 4);
}

#[test]
fn request_metadata_extraction_and_include_usage_injection() {
    let streaming_no_opts = br#"{"model":"gpt-4o","max_completion_tokens":2048,"stream":true,"messages":[{"role":"user","content":"hi"}]}"#;
    let meta = extract_request_metadata(streaming_no_opts).unwrap();
    assert_eq!(meta.model.as_deref(), Some("gpt-4o"));
    assert_eq!(meta.max_tokens, Some(2048));
    assert!(meta.stream);

    // Must inject stream_options.include_usage = true.
    let rewritten = inject_openai_include_usage(streaming_no_opts)
        .unwrap()
        .expect("should inject include_usage");
    let v: serde_json::Value = serde_json::from_slice(&rewritten).unwrap();
    assert_eq!(
        v["stream_options"]["include_usage"],
        serde_json::Value::Bool(true)
    );

    // Re-running on already-injected payload is a zero-rewrite no-op.
    assert!(inject_openai_include_usage(&rewritten).unwrap().is_none());

    // Non-streaming request is untouched.
    let non_streaming = br#"{"model":"gpt-4o","stream":false,"messages":[]}"#;
    assert!(inject_openai_include_usage(non_streaming)
        .unwrap()
        .is_none());
}
