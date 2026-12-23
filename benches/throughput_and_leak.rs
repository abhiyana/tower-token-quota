use std::time::Duration;

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use tower_token_quota::{
    BudgetLedgerSpec, LeaseId, MemoryStore, OpenAiParser, QuotaPolicy, QuotaStore, QuotaUnits,
    RateLimitSpec, ScopeKey, ScopedPolicy, UsageParser,
};

fn bench_memory_store_single_scope(c: &mut Criterion) {
    let store = MemoryStore::new();
    let scope = ScopeKey::tenant_scoped("org_bench", "org");
    let policy = QuotaPolicy::rate_and_budget(
        RateLimitSpec::new(
            QuotaUnits::from_tokens(1_000_000_000),
            QuotaUnits::from_tokens(1_000_000_000),
        ),
        BudgetLedgerSpec::fixed_window(
            QuotaUnits::from_tokens(1_000_000_000_000),
            Duration::from_secs(86_400),
        ),
    );
    let scopes = [ScopedPolicy::new(scope.clone(), policy)];
    let scope_keys = [scope];

    // Warm up shard entry so benchmark measures steady-state hot path.
    let warmup_id = LeaseId::next();
    store
        .try_reserve_sync(warmup_id, &scopes, QuotaUnits::from_tokens(1_024))
        .unwrap()
        .unwrap();
    store.settle_nonblocking(
        warmup_id,
        &scope_keys,
        QuotaUnits::from_tokens(1_024),
        QuotaUnits::from_tokens(256),
    );

    c.bench_function("memory_store_reserve_and_settle_single_scope", |b| {
        b.iter(|| {
            let id = LeaseId::next();
            let grant = store
                .try_reserve_sync(
                    id,
                    black_box(&scopes),
                    black_box(QuotaUnits::from_tokens(1_024)),
                )
                .unwrap()
                .unwrap();
            black_box(grant.min_remaining);
            store.settle_nonblocking(
                id,
                black_box(&scope_keys),
                QuotaUnits::from_tokens(1_024),
                QuotaUnits::from_tokens(256),
            );
        });
    });
}

fn bench_memory_store_multi_scope(c: &mut Criterion) {
    let store = MemoryStore::new();
    let org = ScopeKey::tenant_scoped("org_bench_multi", "org");
    let user = ScopeKey::tenant_scoped("org_bench_multi", "user:42");
    let policy = QuotaPolicy::budget_only(BudgetLedgerSpec::prepaid(
        QuotaUnits::from_tokens(1_000_000_000_000),
    ));
    let scopes = [
        ScopedPolicy::new(org.clone(), policy.clone()),
        ScopedPolicy::new(user.clone(), policy),
    ];
    let scope_keys = [org, user];

    c.bench_function("memory_store_reserve_and_settle_org_plus_user", |b| {
        b.iter(|| {
            let id = LeaseId::next();
            let grant = store
                .try_reserve_sync(
                    id,
                    black_box(&scopes),
                    black_box(QuotaUnits::from_tokens(1_024)),
                )
                .unwrap()
                .unwrap();
            black_box(grant.min_remaining);
            store.settle_nonblocking(
                id,
                black_box(&scope_keys),
                QuotaUnits::from_tokens(1_024),
                QuotaUnits::from_tokens(256),
            );
        });
    });
}

fn bench_sse_parser_hot_path(c: &mut Criterion) {
    let delta_chunk =
        b"data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello streaming world!\"}}]}\n\n";
    let usage_chunk =
        b"data: {\"id\":\"chatcmpl-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":1024,\"completion_tokens\":256,\"prompt_tokens_details\":{\"cached_tokens\":512}}}\n\n";

    c.bench_function("sse_openai_parser_delta_frame_zero_serde", |b| {
        let mut parser = OpenAiParser::new();
        b.iter(|| {
            parser.on_chunk(black_box(delta_chunk));
            black_box(parser.live_estimated_output_tokens());
        });
    });

    c.bench_function("sse_openai_parser_usage_frame", |b| {
        b.iter(|| {
            let mut parser = OpenAiParser::new();
            parser.on_chunk(black_box(usage_chunk));
            black_box(parser.finish());
        });
    });
}

criterion_group!(
    benches,
    bench_memory_store_single_scope,
    bench_memory_store_multi_scope,
    bench_sse_parser_hot_path
);
criterion_main!(benches);
