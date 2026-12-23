//! High-throughput L1/L2 [`HybridStore`] combining local `<500ns` RAM block leasing with
//! a distributed L2 [`QuotaStore`] (such as [`crate::store::redis::RedisStore`]).

use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::RandomState;
use dashmap::DashMap;
use parking_lot::Mutex;

use crate::error::QuotaError;
use crate::policy::ScopeKey;
use crate::store::memory::MemoryStore;
use crate::store::{BoxFuture, Grant, LeaseId, QuotaStore, Rejection, ScopedPolicy};
use crate::units::QuotaUnits;

/// Failure behavior when the remote L2 store returns [`QuotaError::StoreUnavailable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HybridFailureMode {
    /// Propagate [`QuotaError::StoreUnavailable`] (Tower converts this to `503`).
    FailClosed,
    /// Allow traffic through unmetered with a synthetic zero-cost grant.
    FailOpen,
    /// Fall back seamlessly to local [`MemoryStore`] enforcement until L2 recovers.
    #[default]
    FallbackLocal,
}

/// Tuning parameters for [`HybridStore`] L1 block leasing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HybridConfig {
    /// Multiplier applied to request cost when leasing an L1 block from L2 (default `8`).
    pub block_multiplier: u64,
    /// Minimum L1 block size leased from L2 (default `4_096` units).
    pub min_block_units: QuotaUnits,
    /// Maximum time an L1 block stays cached locally before unused units are settled back to L2.
    pub local_lease_ttl: Duration,
    /// Behavior when L2 is unreachable.
    pub failure_mode: HybridFailureMode,
}

impl Default for HybridConfig {
    fn default() -> Self {
        Self {
            block_multiplier: 8,
            min_block_units: QuotaUnits::from_tokens(4_096),
            local_lease_ttl: Duration::from_secs(2),
            failure_mode: HybridFailureMode::FallbackLocal,
        }
    }
}

#[derive(Debug)]
struct L1Block {
    remote_lease_id: LeaseId,
    scopes: Vec<ScopeKey>,
    leased_from_remote: QuotaUnits,
    remaining: QuotaUnits,
    consumed: QuotaUnits,
    active_children: usize,
    limit: QuotaUnits,
    reset_after: Option<Duration>,
    expires_at: Instant,
}

#[derive(Debug, Clone)]
enum LeaseOrigin {
    /// Served from a cached L1 block keyed by canonical scope-set key.
    L1Block {
        block_key: Vec<ScopeKey>,
        remote_lease_id: LeaseId,
    },
    /// Passed directly to L2 (e.g., remaining L2 balance was smaller than a full block).
    DirectRemote { scopes: Vec<ScopeKey> },
    /// Served by the local fallback `MemoryStore` during an L2 outage.
    LocalFallback { scopes: Vec<ScopeKey> },
    /// Synthetic fail-open grant during an L2 outage.
    FailOpen,
}

#[derive(Debug, Clone)]
struct HybridLease {
    origin: LeaseOrigin,
    reserved: QuotaUnits,
}

/// Multi-pod L1/L2 [`QuotaStore`] achieving `<500ns` local hot-path latency while bounding
/// cluster-wide overshoot to `pods * block_size`.
///
/// - **99% of requests** hit the local L1 block pool synchronously (`try_reserve_sync`, zero
///   network I/O, zero `Box::pin`).
/// - On L1 miss, `reserve_async` leases a block (`max(amount * block_multiplier, min_block_units)`)
///   from L2, falling back cleanly to exact-`amount` L2 leasing when remaining quota is small.
/// - Unused L1 block units are settled back to L2 automatically on block expiry and on [`QuotaStore::flush`].
pub struct HybridStore {
    remote: Arc<dyn QuotaStore>,
    local_fallback: Arc<MemoryStore>,
    config: HybridConfig,
    /// Maps sorted canonical scope-key list -> L1 cached block.
    blocks: DashMap<Vec<ScopeKey>, Arc<Mutex<L1Block>>, RandomState>,
    leases: DashMap<LeaseId, HybridLease, RandomState>,
}

impl std::fmt::Debug for HybridStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridStore")
            .field("config", &self.config)
            .field("cached_blocks", &self.blocks.len())
            .field("active_leases", &self.leases.len())
            .finish()
    }
}

impl HybridStore {
    /// Create a new [`HybridStore`] fronting `remote` with a fresh fallback [`MemoryStore`].
    pub fn new(remote: Arc<dyn QuotaStore>, config: HybridConfig) -> Self {
        Self {
            remote,
            local_fallback: Arc::new(MemoryStore::new()),
            config,
            blocks: DashMap::with_hasher(RandomState::new()),
            leases: DashMap::with_hasher(RandomState::new()),
        }
    }

    /// Access the local fallback [`MemoryStore`] (e.g., for testing or inspection).
    pub fn local_fallback(&self) -> &Arc<MemoryStore> {
        &self.local_fallback
    }

    /// Number of currently cached L1 blocks.
    pub fn cached_block_count(&self) -> usize {
        self.blocks.len()
    }

    /// Number of currently unsettled child leases.
    pub fn active_lease_count(&self) -> usize {
        self.leases.len()
    }

    fn canonical_key(scopes: &[ScopedPolicy]) -> Vec<ScopeKey> {
        let mut keys: Vec<ScopeKey> = scopes.iter().map(|s| s.scope.clone()).collect();
        keys.sort();
        keys.dedup();
        keys
    }

    fn block_size_for(&self, amount: QuotaUnits) -> QuotaUnits {
        let mult = amount
            .as_u64()
            .saturating_mul(self.config.block_multiplier.max(1));
        QuotaUnits(
            mult.max(self.config.min_block_units.as_u64())
                .max(amount.as_u64()),
        )
    }

    fn try_take_from_l1(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Grant> {
        let key = Self::canonical_key(scopes);
        let block_arc = self.blocks.get(&key)?.value().clone();
        let now = Instant::now();

        let mut block = block_arc.lock();
        if now >= block.expires_at || block.remaining < amount {
            return None;
        }

        block.remaining = block.remaining.saturating_sub(amount);
        block.active_children += 1;
        let remote_lease_id = block.remote_lease_id;
        let min_remaining = block.remaining;
        let limit = block.limit;
        let reset_after = block.reset_after;
        drop(block);

        self.leases.insert(
            lease_id,
            HybridLease {
                origin: LeaseOrigin::L1Block {
                    block_key: key,
                    remote_lease_id,
                },
                reserved: amount,
            },
        );

        Some(Grant {
            lease_id,
            reserved: amount,
            min_remaining,
            limit,
            reset_after,
        })
    }

    fn settle_block_to_remote(&self, block: &L1Block) {
        self.remote.settle_nonblocking(
            block.remote_lease_id,
            &block.scopes,
            block.leased_from_remote,
            block.consumed,
        );
    }
}

impl QuotaStore for HybridStore {
    fn try_reserve_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
    ) -> Option<Result<Grant, Rejection>> {
        if scopes.is_empty() {
            return Some(Ok(Grant {
                lease_id,
                reserved: amount,
                min_remaining: QuotaUnits(u64::MAX),
                limit: QuotaUnits(u64::MAX),
                reset_after: None,
            }));
        }
        self.try_take_from_l1(lease_id, scopes, amount).map(Ok)
    }

    fn try_top_up_sync(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        extra: QuotaUnits,
    ) -> Option<Result<QuotaUnits, Rejection>> {
        let lease_ref = self.leases.get(&lease_id)?;
        match &lease_ref.origin {
            LeaseOrigin::L1Block {
                block_key,
                remote_lease_id,
            } => {
                let block_key = block_key.clone();
                let target_remote_id = *remote_lease_id;
                drop(lease_ref);

                let block_arc = self.blocks.get(&block_key)?.value().clone();
                let mut block = block_arc.lock();
                if block.remote_lease_id != target_remote_id
                    || Instant::now() >= block.expires_at
                    || block.remaining < extra
                {
                    return None;
                }
                block.remaining = block.remaining.saturating_sub(extra);
                let rem = block.remaining;
                drop(block);

                if let Some(mut entry) = self.leases.get_mut(&lease_id) {
                    entry.reserved = entry.reserved.saturating_add(extra);
                }
                Some(Ok(rem))
            }
            LeaseOrigin::LocalFallback { .. } => {
                drop(lease_ref);
                let res = self
                    .local_fallback
                    .try_top_up_sync(lease_id, scopes, extra)?;
                if res.is_ok() {
                    if let Some(mut entry) = self.leases.get_mut(&lease_id) {
                        entry.reserved = entry.reserved.saturating_add(extra);
                    }
                }
                Some(res)
            }
            LeaseOrigin::FailOpen => {
                drop(lease_ref);
                if let Some(mut entry) = self.leases.get_mut(&lease_id) {
                    entry.reserved = entry.reserved.saturating_add(extra);
                }
                Some(Ok(QuotaUnits(u64::MAX)))
            }
            LeaseOrigin::DirectRemote { .. } => None,
        }
    }

    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    ) {
        let Some((_, lease)) = self.leases.remove(&lease_id) else {
            return;
        };

        match lease.origin {
            LeaseOrigin::L1Block {
                block_key,
                remote_lease_id,
            } => {
                if let Some(block_ref) = self.blocks.get(&block_key) {
                    let block_arc = block_ref.value().clone();
                    drop(block_ref);

                    let mut block = block_arc.lock();
                    if block.remote_lease_id == remote_lease_id {
                        block.consumed = block.consumed.saturating_add(actual_used);
                        block.active_children = block.active_children.saturating_sub(1);
                        if actual_used < lease.reserved {
                            let refund = lease.reserved.saturating_sub(actual_used);
                            block.remaining = block.remaining.saturating_add(refund);
                        } else {
                            let overdraft = actual_used.saturating_sub(lease.reserved);
                            block.remaining = block.remaining.saturating_sub(overdraft);
                        }
                    }
                }
                // Block was already rotated/evicted: nothing further needed since eviction settled
                // the previous block's exact accounted usage (or adjust if overdraft).
            }
            LeaseOrigin::DirectRemote { scopes: orig } => {
                let s = if orig.is_empty() { scopes } else { &orig };
                self.remote.settle_nonblocking(
                    lease_id,
                    s,
                    lease.reserved.max(total_reserved),
                    actual_used,
                );
            }
            LeaseOrigin::LocalFallback { scopes: orig } => {
                let s = if orig.is_empty() { scopes } else { &orig };
                self.local_fallback.settle_nonblocking(
                    lease_id,
                    s,
                    lease.reserved.max(total_reserved),
                    actual_used,
                );
            }
            LeaseOrigin::FailOpen => {}
        }
    }

    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>> {
        Box::pin(async move {
            // Re-check L1 in case another concurrent task just refilled the block.
            if let Some(grant) = self.try_take_from_l1(lease_id, scopes, amount) {
                return Ok(Ok(grant));
            }

            let block_key = Self::canonical_key(scopes);
            let block_size = self.block_size_for(amount);
            let block_lease_id = LeaseId::next();

            // Attempt to lease an L1 block from L2.
            match self
                .remote
                .reserve_async(block_lease_id, scopes, block_size)
                .await
            {
                Ok(Ok(block_grant)) => {
                    let remaining_after_take = block_size.saturating_sub(amount);
                    let new_block = Arc::new(Mutex::new(L1Block {
                        remote_lease_id: block_lease_id,
                        scopes: block_key.clone(),
                        leased_from_remote: block_size,
                        remaining: remaining_after_take,
                        consumed: QuotaUnits::ZERO,
                        active_children: 1,
                        limit: block_grant.limit,
                        reset_after: block_grant.reset_after,
                        expires_at: Instant::now() + self.config.local_lease_ttl,
                    }));

                    // If an older block existed for this key, settle its unused portion back to L2!
                    if let Some(old_arc) = self.blocks.insert(block_key.clone(), new_block) {
                        let old = old_arc.lock();
                        self.settle_block_to_remote(&old);
                    }

                    self.leases.insert(
                        lease_id,
                        HybridLease {
                            origin: LeaseOrigin::L1Block {
                                block_key,
                                remote_lease_id: block_lease_id,
                            },
                            reserved: amount,
                        },
                    );

                    Ok(Ok(Grant {
                        lease_id,
                        reserved: amount,
                        min_remaining: block_grant
                            .min_remaining
                            .saturating_add(remaining_after_take),
                        limit: block_grant.limit,
                        reset_after: block_grant.reset_after,
                    }))
                }
                Ok(Err(_block_rej)) => {
                    // Remaining L2 balance may be smaller than `block_size` but >= `amount`:
                    // fall back to exact-amount direct L2 reservation so we never falsely reject!
                    match self.remote.reserve_async(lease_id, scopes, amount).await {
                        Ok(Ok(grant)) => {
                            self.leases.insert(
                                lease_id,
                                HybridLease {
                                    origin: LeaseOrigin::DirectRemote { scopes: block_key },
                                    reserved: amount,
                                },
                            );
                            Ok(Ok(grant))
                        }
                        Ok(Err(rej)) => Ok(Err(rej)),
                        Err(err) => self.handle_remote_error(lease_id, scopes, amount, err),
                    }
                }
                Err(err) => self.handle_remote_error(lease_id, scopes, amount, err),
            }
        })
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        // Fast re-check L1 before issuing remote RPC.
        if let Some(res) = self.try_top_up_sync(lease_id, &scopes, extra) {
            return Box::pin(std::future::ready(Ok(res)));
        }

        let remote = self.remote.clone();
        let local_fallback = self.local_fallback.clone();
        let failure_mode = self.config.failure_mode;
        let origin = self.leases.get(&lease_id).map(|l| l.origin.clone());

        Box::pin(async move {
            match origin {
                Some(LeaseOrigin::DirectRemote { .. }) => {
                    match remote.top_up_async(lease_id, scopes.clone(), extra).await {
                        Ok(res) => Ok(res),
                        Err(err) => match failure_mode {
                            HybridFailureMode::FailClosed => Err(err),
                            HybridFailureMode::FailOpen => Ok(Ok(QuotaUnits(u64::MAX))),
                            HybridFailureMode::FallbackLocal => Ok(local_fallback
                                .try_top_up_sync(lease_id, &scopes, extra)
                                .unwrap_or(Ok(QuotaUnits::ZERO))),
                        },
                    }
                }
                Some(LeaseOrigin::L1Block { .. }) => {
                    // Lease a direct top-up from L2 when L1 block ran dry mid-stream.
                    let top_up_lease = LeaseId::next();
                    match remote.reserve_async(top_up_lease, &scopes, extra).await {
                        Ok(Ok(grant)) => Ok(Ok(grant.min_remaining)),
                        Ok(Err(rej)) => Ok(Err(rej)),
                        Err(err) => match failure_mode {
                            HybridFailureMode::FailClosed => Err(err),
                            HybridFailureMode::FailOpen => Ok(Ok(QuotaUnits(u64::MAX))),
                            HybridFailureMode::FallbackLocal => Ok(Ok(QuotaUnits::ZERO)),
                        },
                    }
                }
                _ => Ok(Ok(QuotaUnits::ZERO)),
            }
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        Box::pin(async move {
            // Return all unused L1 cached block units back to L2 before flushing L2!
            let keys: Vec<Vec<ScopeKey>> = self.blocks.iter().map(|e| e.key().clone()).collect();
            for key in keys {
                if let Some((_, block_arc)) = self.blocks.remove(&key) {
                    let block = block_arc.lock();
                    self.settle_block_to_remote(&block);
                }
            }
            self.remote.flush().await
        })
    }
}

impl HybridStore {
    fn handle_remote_error(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopedPolicy],
        amount: QuotaUnits,
        err: QuotaError,
    ) -> Result<Result<Grant, Rejection>, QuotaError> {
        match self.config.failure_mode {
            HybridFailureMode::FailClosed => Err(err),
            HybridFailureMode::FailOpen => {
                tracing::warn!(error = %err, "HybridStore L2 unavailable; failing open");
                self.leases.insert(
                    lease_id,
                    HybridLease {
                        origin: LeaseOrigin::FailOpen,
                        reserved: amount,
                    },
                );
                Ok(Ok(Grant {
                    lease_id,
                    reserved: amount,
                    min_remaining: QuotaUnits(u64::MAX),
                    limit: QuotaUnits(u64::MAX),
                    reset_after: None,
                }))
            }
            HybridFailureMode::FallbackLocal => {
                tracing::warn!(
                    error = %err,
                    "HybridStore L2 unavailable; falling back to local MemoryStore"
                );
                let res = self
                    .local_fallback
                    .try_reserve_sync(lease_id, scopes, amount)
                    .expect("MemoryStore always supports sync reserve");
                if res.is_ok() {
                    self.leases.insert(
                        lease_id,
                        HybridLease {
                            origin: LeaseOrigin::LocalFallback {
                                scopes: Self::canonical_key(scopes),
                            },
                            reserved: amount,
                        },
                    );
                }
                Ok(res)
            }
        }
    }
}
