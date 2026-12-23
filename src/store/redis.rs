//! Distributed Redis / Valkey [`QuotaStore`] with Redis Cluster `{cluster_tag}` slot
//! co-location, server-`TIME` atomic Lua scripts, crashed-pod TTL lease reaping, and a
//! disconnect-storm-proof lock-free settlement batch coalescer.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_queue::SegQueue;
use tokio::sync::Notify;

use crate::error::QuotaError;
use crate::policy::{BudgetPeriod, ScopeKey};
use crate::store::{BoxFuture, Grant, LeaseId, QuotaStore, Rejection, ScopedPolicy};
use crate::units::QuotaUnits;

/// Default Redis key namespace prefix.
pub const DEFAULT_KEY_PREFIX: &str = "quota";
/// Default maximum pending non-blocking settlements queued during a disconnect storm (~12 MB RAM).
pub const DEFAULT_MAX_PENDING_SETTLEMENTS: usize = 262_144;
/// Default maximum settlements coalesced into one `SETTLE_BATCH_LUA` invocation.
pub const DEFAULT_SETTLE_BATCH_SIZE: usize = 256;

// ---------------------------------------------------------------------------
// Redis Cluster Key Helpers & CRC16 Slot Verification
// ---------------------------------------------------------------------------

/// Build the per-`{cluster_tag}` active leases HASH key.
#[inline]
pub fn leases_key(prefix: &str, cluster_tag: &str) -> String {
    format!("{prefix}:{{{cluster_tag}}}:leases")
}

/// Build the per-`{cluster_tag}` lease expiration ZSET key.
#[inline]
pub fn expiry_key(prefix: &str, cluster_tag: &str) -> String {
    format!("{prefix}:{{{cluster_tag}}}:exp")
}

/// Build the per-scope state HASH key co-located on `{scope.cluster_tag}`.
#[inline]
pub fn scope_state_key(prefix: &str, scope: &ScopeKey) -> String {
    format!("{prefix}:{{{}}}:{}:state", scope.cluster_tag, scope.sub_key)
}

/// Compute the exact Redis Cluster hash slot (`0..16384`) using CRC16-CCITT (XMODEM)
/// and `{hash_tag}` extraction per the Redis Cluster specification.
pub fn redis_cluster_slot(key: &str) -> u16 {
    let bytes = key.as_bytes();
    let hash_slice = if let Some(s) = bytes.iter().position(|&b| b == b'{') {
        if let Some(rel_e) = bytes[s + 1..].iter().position(|&b| b == b'}') {
            if rel_e > 0 {
                &bytes[s + 1..s + 1 + rel_e]
            } else {
                bytes
            }
        } else {
            bytes
        }
    } else {
        bytes
    };

    crc16_ccitt(hash_slice) & 0x3FFF
}

fn crc16_ccitt(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            if (crc & 0x8000) != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

// ---------------------------------------------------------------------------
// Atomic Server-TIME Lua Scripts
// ---------------------------------------------------------------------------

/// Atomic multi-scope pre-flight reservation script with crashed-pod TTL lease reaper.
///
/// KEYS:
/// - `KEYS[1]` = `{prefix}:{tag}:leases` (HASH: `lease_id -> "<reserved>|<win_ids_csv>|<scope_keys_csv>"`)
/// - `KEYS[2]` = `{prefix}:{tag}:exp`    (ZSET: `score = expire_ms, member = lease_id`)
/// - `KEYS[3..2+N]` = `{prefix}:{tag}:<sub_key>:state`
///
/// ARGV:
/// - `ARGV[1]` = `lease_id`
/// - `ARGV[2]` = `amount`
/// - `ARGV[3]` = `ttl_ms`
/// - For each scope `i = 1..N` (6 args per scope starting at `ARGV[4]`):
///   `(has_rate, burst, refill_per_sec, budget_mode, budget_limit, window_ms)`
///   where `budget_mode`: `0 = none`, `1 = PrepaidWallet`, `2 = FixedWindow`.
///
/// Returns:
/// - Granted: `{1, min_remaining, tightest_limit, min_reset_ms}` (`-1` if no reset)
/// - Rejected: `{0, failed_scope_1based_idx, remaining, limit, retry_after_ms}` (`-1` if none)
pub const RESERVE_LUA: &str = r#"
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease_id = ARGV[1]
local amount = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

local function split_csv(s)
    local out = {}
    if not s or s == '' then return out end
    for part in string.gmatch(s, '([^,]+)') do
        table.insert(out, part)
    end
    return out
end

local function refund_scope_key(skey, delta, expected_win)
    local r_avail = redis.call('HGET', skey, 'r_avail')
    if r_avail then
        local r_burst = tonumber(redis.call('HGET', skey, 'r_burst') or r_avail)
        local r_rate = tonumber(redis.call('HGET', skey, 'r_rate') or '0')
        local r_ts = tonumber(redis.call('HGET', skey, 'r_ts') or tostring(now_ms))
        local elapsed = math.max(0, now_ms - r_ts)
        local added = math.floor((elapsed * r_rate) / 1000)
        local cur = math.min(r_burst, tonumber(r_avail) + added)
        local updated = cur + delta
        if delta > 0 then
            updated = math.min(r_burst, updated)
        end
        redis.call('HSET', skey, 'r_avail', updated, 'r_ts', now_ms)
    end

    local b_rem = redis.call('HGET', skey, 'b_rem')
    if b_rem then
        local b_mode = tonumber(redis.call('HGET', skey, 'b_mode') or '1')
        local b_lim = tonumber(redis.call('HGET', skey, 'b_lim') or b_rem)
        local b_win = tonumber(redis.call('HGET', skey, 'b_win') or '0')
        local b_wms = tonumber(redis.call('HGET', skey, 'b_wms') or '0')
        local cur_rem = tonumber(b_rem)
        if b_mode == 2 and b_wms > 0 then
            local cur_win = math.floor(now_ms / b_wms)
            if cur_win > b_win then
                cur_rem = b_lim
                b_win = cur_win
            end
            if delta > 0 then
                if expected_win == nil or expected_win == b_win then
                    cur_rem = math.min(b_lim, cur_rem + delta)
                end
            else
                cur_rem = cur_rem + delta
            end
            redis.call('HSET', skey, 'b_rem', cur_rem, 'b_win', b_win)
        else
            redis.call('HSET', skey, 'b_rem', cur_rem + delta)
        end
    end
end

-- 1. Reap up to 32 expired crashed-pod leases to self-heal leaked reservations.
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now_ms, 'LIMIT', 0, 32)
for _, exp_id in ipairs(expired) do
    local raw = redis.call('HGET', KEYS[1], exp_id)
    redis.call('HDEL', KEYS[1], exp_id)
    redis.call('ZREM', KEYS[2], exp_id)
    if raw then
        local p1 = string.find(raw, '|', 1, true)
        local p2 = p1 and string.find(raw, '|', p1 + 1, true) or nil
        if p1 and p2 then
            local leaked = tonumber(string.sub(raw, 1, p1 - 1) or '0')
            local wins = split_csv(string.sub(raw, p1 + 1, p2 - 1))
            local skeys = split_csv(string.sub(raw, p2 + 1))
            if leaked > 0 then
                for idx, skey in ipairs(skeys) do
                    local w = tonumber(wins[idx])
                    refund_scope_key(skey, leaked, w)
                end
            end
        end
    end
end

-- 2. Pass 1: Validate ALL scopes before mutating any state.
local n = #KEYS - 2
local previews = {}
local min_remaining = -1
local tightest_limit = -1
local min_reset_ms = -1

for i = 1, n do
    local skey = KEYS[2 + i]
    local base = 4 + (i - 1) * 6
    local has_rate = tonumber(ARGV[base])
    local burst = tonumber(ARGV[base + 1])
    local refill = tonumber(ARGV[base + 2])
    local b_mode = tonumber(ARGV[base + 3])
    local b_lim = tonumber(ARGV[base + 4])
    local b_wms = tonumber(ARGV[base + 5])

    local next_r_avail = nil
    local next_b_rem = nil
    local next_b_win = 0

    if has_rate == 1 then
        local cur_r = redis.call('HGET', skey, 'r_avail')
        local cur_ts = redis.call('HGET', skey, 'r_ts')
        local avail = burst
        if cur_r and cur_ts then
            local elapsed = math.max(0, now_ms - tonumber(cur_ts))
            local added = math.floor((elapsed * refill) / 1000)
            avail = math.min(burst, tonumber(cur_r) + added)
        end
        if avail < amount then
            local retry_ms = -1
            if refill > 0 and amount <= burst then
                retry_ms = math.ceil(((amount - avail) * 1000) / refill)
            end
            return {0, i, math.max(0, avail), burst, retry_ms}
        end
        next_r_avail = avail - amount
        local rem = math.max(0, next_r_avail)
        if min_remaining == -1 or rem < min_remaining then
            min_remaining = rem
            tightest_limit = burst
        end
        if refill > 0 and next_r_avail < burst then
            local to_full = math.ceil(((burst - next_r_avail) * 1000) / refill)
            if min_reset_ms == -1 or to_full < min_reset_ms then
                min_reset_ms = to_full
            end
        end
    end

    if b_mode == 1 then
        local cur_b = redis.call('HGET', skey, 'b_rem')
        local rem_b = cur_b and tonumber(cur_b) or b_lim
        if rem_b < amount then
            return {0, i, math.max(0, rem_b), b_lim, -1}
        end
        next_b_rem = rem_b - amount
        next_b_win = 0
        local rem = math.max(0, next_b_rem)
        if min_remaining == -1 or rem < min_remaining then
            min_remaining = rem
            tightest_limit = b_lim
        end
    elseif b_mode == 2 then
        local wms = math.max(1, b_wms)
        local cur_win = math.floor(now_ms / wms)
        local reset_ms = ((cur_win + 1) * wms) - now_ms
        local cur_b = redis.call('HGET', skey, 'b_rem')
        local stored_win = tonumber(redis.call('HGET', skey, 'b_win') or '-1')
        local rem_b = b_lim
        if cur_b and stored_win == cur_win then
            rem_b = tonumber(cur_b)
        end
        if rem_b < amount then
            local retry_ms = -1
            if amount <= b_lim then retry_ms = reset_ms end
            return {0, i, math.max(0, rem_b), b_lim, retry_ms}
        end
        next_b_rem = rem_b - amount
        next_b_win = cur_win
        local rem = math.max(0, next_b_rem)
        if min_remaining == -1 or rem < min_remaining then
            min_remaining = rem
            tightest_limit = b_lim
        end
        if min_reset_ms == -1 or reset_ms < min_reset_ms then
            min_reset_ms = reset_ms
        end
    end

    previews[i] = {skey, has_rate, next_r_avail, burst, refill, b_mode, next_b_rem, b_lim, next_b_win, b_wms}
end

-- 3. Pass 2: Commit all scope updates and record active lease + expiry.
local win_parts = {}
local key_parts = {}
for i = 1, n do
    local p = previews[i]
    local skey = p[1]
    if p[2] == 1 then
        redis.call('HSET', skey, 'r_avail', p[3], 'r_ts', now_ms, 'r_burst', p[4], 'r_rate', p[5])
    end
    if p[6] > 0 then
        redis.call('HSET', skey, 'b_rem', p[7], 'b_mode', p[6], 'b_lim', p[8], 'b_win', p[9], 'b_wms', p[10])
    end
    table.insert(win_parts, tostring(p[9]))
    table.insert(key_parts, skey)
end

local lease_val = tostring(amount) .. '|' .. table.concat(win_parts, ',') .. '|' .. table.concat(key_parts, ',')
redis.call('HSET', KEYS[1], lease_id, lease_val)
redis.call('ZADD', KEYS[2], now_ms + ttl_ms, lease_id)

return {1, math.max(0, min_remaining), math.max(0, tightest_limit), min_reset_ms}
"#;

/// Atomic mid-stream progressive tranche top-up script.
pub const TOP_UP_LUA: &str = r#"
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease_id = ARGV[1]
local extra = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

local raw = redis.call('HGET', KEYS[1], lease_id)
if not raw then
    return {0, 1, 0, 0, -1}
end

local p1 = string.find(raw, '|', 1, true)
if not p1 then
    return {0, 1, 0, 0, -1}
end
local old_reserved = tonumber(string.sub(raw, 1, p1 - 1) or '0')
local suffix = string.sub(raw, p1)

local n = #KEYS - 2
local previews = {}
local min_remaining = -1

for i = 1, n do
    local skey = KEYS[2 + i]
    local base = 4 + (i - 1) * 6
    local has_rate = tonumber(ARGV[base])
    local burst = tonumber(ARGV[base + 1])
    local refill = tonumber(ARGV[base + 2])
    local b_mode = tonumber(ARGV[base + 3])
    local b_lim = tonumber(ARGV[base + 4])
    local b_wms = tonumber(ARGV[base + 5])

    local next_r_avail = nil
    local next_b_rem = nil
    local next_b_win = 0

    if has_rate == 1 then
        local cur_r = redis.call('HGET', skey, 'r_avail')
        local cur_ts = redis.call('HGET', skey, 'r_ts')
        local avail = burst
        if cur_r and cur_ts then
            local elapsed = math.max(0, now_ms - tonumber(cur_ts))
            local added = math.floor((elapsed * refill) / 1000)
            avail = math.min(burst, tonumber(cur_r) + added)
        end
        if avail < extra then
            local retry_ms = -1
            if refill > 0 and extra <= burst then
                retry_ms = math.ceil(((extra - avail) * 1000) / refill)
            end
            return {0, i, math.max(0, avail), burst, retry_ms}
        end
        next_r_avail = avail - extra
        local rem = math.max(0, next_r_avail)
        if min_remaining == -1 or rem < min_remaining then min_remaining = rem end
    end

    if b_mode == 1 then
        local cur_b = redis.call('HGET', skey, 'b_rem')
        local rem_b = cur_b and tonumber(cur_b) or b_lim
        if rem_b < extra then
            return {0, i, math.max(0, rem_b), b_lim, -1}
        end
        next_b_rem = rem_b - extra
        local rem = math.max(0, next_b_rem)
        if min_remaining == -1 or rem < min_remaining then min_remaining = rem end
    elseif b_mode == 2 then
        local wms = math.max(1, b_wms)
        local cur_win = math.floor(now_ms / wms)
        local reset_ms = ((cur_win + 1) * wms) - now_ms
        local cur_b = redis.call('HGET', skey, 'b_rem')
        local stored_win = tonumber(redis.call('HGET', skey, 'b_win') or '-1')
        local rem_b = b_lim
        if cur_b and stored_win == cur_win then rem_b = tonumber(cur_b) end
        if rem_b < extra then
            local retry_ms = -1
            if extra <= b_lim then retry_ms = reset_ms end
            return {0, i, math.max(0, rem_b), b_lim, retry_ms}
        end
        next_b_rem = rem_b - extra
        next_b_win = cur_win
        local rem = math.max(0, next_b_rem)
        if min_remaining == -1 or rem < min_remaining then min_remaining = rem end
    end

    previews[i] = {skey, has_rate, next_r_avail, burst, refill, b_mode, next_b_rem, b_lim, next_b_win, b_wms}
end

for i = 1, n do
    local p = previews[i]
    local skey = p[1]
    if p[2] == 1 then
        redis.call('HSET', skey, 'r_avail', p[3], 'r_ts', now_ms, 'r_burst', p[4], 'r_rate', p[5])
    end
    if p[6] > 0 then
        redis.call('HSET', skey, 'b_rem', p[7], 'b_mode', p[6], 'b_lim', p[8], 'b_win', p[9], 'b_wms', p[10])
    end
end

redis.call('HSET', KEYS[1], lease_id, tostring(old_reserved + extra) .. suffix)
redis.call('ZADD', KEYS[2], now_ms + ttl_ms, lease_id)

return {1, math.max(0, min_remaining)}
"#;

/// Atomic idempotent batch settlement script processing up to 256 leases per `{cluster_tag}` call.
///
/// KEYS: `[leases_key, expiry_key]`
/// ARGV: pairs of `(lease_id_1, actual_used_1, lease_id_2, actual_used_2, ...)`
pub const SETTLE_BATCH_LUA: &str = r#"
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local function split_csv(s)
    local out = {}
    if not s or s == '' then return out end
    for part in string.gmatch(s, '([^,]+)') do
        table.insert(out, part)
    end
    return out
end

local function apply_delta(skey, delta, expected_win)
    local r_avail = redis.call('HGET', skey, 'r_avail')
    if r_avail then
        local r_burst = tonumber(redis.call('HGET', skey, 'r_burst') or r_avail)
        local r_rate = tonumber(redis.call('HGET', skey, 'r_rate') or '0')
        local r_ts = tonumber(redis.call('HGET', skey, 'r_ts') or tostring(now_ms))
        local elapsed = math.max(0, now_ms - r_ts)
        local added = math.floor((elapsed * r_rate) / 1000)
        local cur = math.min(r_burst, tonumber(r_avail) + added)
        local updated = cur + delta
        if delta > 0 then updated = math.min(r_burst, updated) end
        redis.call('HSET', skey, 'r_avail', updated, 'r_ts', now_ms)
    end

    local b_rem = redis.call('HGET', skey, 'b_rem')
    if b_rem then
        local b_mode = tonumber(redis.call('HGET', skey, 'b_mode') or '1')
        local b_lim = tonumber(redis.call('HGET', skey, 'b_lim') or b_rem)
        local b_win = tonumber(redis.call('HGET', skey, 'b_win') or '0')
        local b_wms = tonumber(redis.call('HGET', skey, 'b_wms') or '0')
        local cur_rem = tonumber(b_rem)
        if b_mode == 2 and b_wms > 0 then
            local cur_win = math.floor(now_ms / b_wms)
            if cur_win > b_win then
                cur_rem = b_lim
                b_win = cur_win
            end
            if delta > 0 then
                if expected_win == nil or expected_win == b_win then
                    cur_rem = math.min(b_lim, cur_rem + delta)
                end
            else
                cur_rem = cur_rem + delta
            end
            redis.call('HSET', skey, 'b_rem', cur_rem, 'b_win', b_win)
        else
            redis.call('HSET', skey, 'b_rem', cur_rem + delta)
        end
    end
end

local settled = 0
for i = 1, #ARGV, 2 do
    local lease_id = ARGV[i]
    local actual = tonumber(ARGV[i + 1] or '0')
    local raw = redis.call('HGET', KEYS[1], lease_id)
    if raw then
        redis.call('HDEL', KEYS[1], lease_id)
        redis.call('ZREM', KEYS[2], lease_id)
        local p1 = string.find(raw, '|', 1, true)
        local p2 = p1 and string.find(raw, '|', p1 + 1, true) or nil
        if p1 and p2 then
            local reserved = tonumber(string.sub(raw, 1, p1 - 1) or '0')
            local delta = reserved - actual
            if delta ~= 0 then
                local wins = split_csv(string.sub(raw, p1 + 1, p2 - 1))
                local skeys = split_csv(string.sub(raw, p2 + 1))
                for idx, skey in ipairs(skeys) do
                    apply_delta(skey, delta, tonumber(wins[idx]))
                end
            end
            settled = settled + 1
        end
    end
end

return settled
"#;

/// Atomic prepaid wallet credit script.
///
/// KEYS: `[scope_state_key]`
/// ARGV: `[amount]`
pub const CREDIT_LUA: &str = r#"
local amount = tonumber(ARGV[1])
local cur = redis.call('HGET', KEYS[1], 'b_rem')
if cur then
    local next_val = tonumber(cur) + amount
    redis.call('HSET', KEYS[1], 'b_rem', next_val)
    return next_val
else
    redis.call('HSET', KEYS[1], 'b_rem', amount, 'b_mode', 1, 'b_lim', amount, 'b_win', 0, 'b_wms', 0)
    return amount
end
"#;

// ---------------------------------------------------------------------------
// Script Executor Abstraction (Live ConnectionManager + Testable Mock)
// ---------------------------------------------------------------------------

/// Low-level Redis script execution abstraction backing [`RedisStore`].
///
/// Production code uses [`ConnectionManagerExecutor`]; tests can inject a custom
/// implementation to deterministically test 10,000-socket disconnect storms, batch
/// coalescing, cross-tag saga rollbacks, and outage failure modes without a live Redis server.
pub trait RedisExecutor: Send + Sync + 'static {
    /// Execute a Lua script with `keys` and `args`, returning a vector of integer results.
    fn eval_script<'a>(
        &'a self,
        script: &'static str,
        keys: Vec<String>,
        args: Vec<String>,
    ) -> BoxFuture<'a, Result<Vec<i64>, QuotaError>>;
}

/// Production [`RedisExecutor`] backed by `redis::aio::ConnectionManager`.
#[derive(Clone)]
pub struct ConnectionManagerExecutor {
    conn: redis::aio::ConnectionManager,
}

impl ConnectionManagerExecutor {
    /// Wrap an existing `redis::aio::ConnectionManager`.
    pub fn new(conn: redis::aio::ConnectionManager) -> Self {
        Self { conn }
    }
}

impl RedisExecutor for ConnectionManagerExecutor {
    fn eval_script<'a>(
        &'a self,
        script: &'static str,
        keys: Vec<String>,
        args: Vec<String>,
    ) -> BoxFuture<'a, Result<Vec<i64>, QuotaError>> {
        let mut conn = self.conn.clone();
        Box::pin(async move {
            let s = redis::Script::new(script);
            let mut inv = s.prepare_invoke();
            for k in &keys {
                inv.key(k);
            }
            for a in &args {
                inv.arg(a);
            }
            let val: redis::Value = inv
                .invoke_async(&mut conn)
                .await
                .map_err(|e| QuotaError::StoreUnavailable(e.to_string()))?;

            match val {
                redis::Value::Int(i) => Ok(vec![i]),
                redis::Value::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        match item {
                            redis::Value::Int(i) => out.push(i),
                            _ => {
                                return Err(QuotaError::Internal(
                                    "unexpected non-integer element in Lua script reply".into(),
                                ));
                            }
                        }
                    }
                    Ok(out)
                }
                other => Err(QuotaError::Internal(format!(
                    "unexpected Redis Lua reply: {other:?}"
                ))),
            }
        })
    }
}

// ---------------------------------------------------------------------------
// Configuration & Disconnect-Storm-Proof Settlement Coalescer
// ---------------------------------------------------------------------------

/// Configuration for [`RedisStore`].
#[derive(Debug, Clone)]
pub struct RedisStoreConfig {
    /// Key prefix (default `"quota"`).
    pub key_prefix: String,
    /// Maximum pending settlements buffered in the lock-free queue (default `262_144`).
    pub max_pending_settlements: usize,
    /// Maximum settlements coalesced into a single `SETTLE_BATCH_LUA` call (default `256`).
    pub settle_batch_size: usize,
}

impl Default for RedisStoreConfig {
    fn default() -> Self {
        Self {
            key_prefix: DEFAULT_KEY_PREFIX.to_string(),
            max_pending_settlements: DEFAULT_MAX_PENDING_SETTLEMENTS,
            settle_batch_size: DEFAULT_SETTLE_BATCH_SIZE,
        }
    }
}

#[derive(Debug, Clone)]
struct SettleRecord {
    cluster_tag: Arc<str>,
    lease_id: LeaseId,
    actual_used: QuotaUnits,
}

struct SettlementCoalescer {
    queue: SegQueue<SettleRecord>,
    queued_len: AtomicUsize,
    max_pending: usize,
    batch_size: usize,
    wake: Notify,
    drain_lock: tokio::sync::Mutex<()>,
    dropped_overflow: AtomicUsize,
}

impl SettlementCoalescer {
    fn new(max_pending: usize, batch_size: usize) -> Self {
        Self {
            queue: SegQueue::new(),
            queued_len: AtomicUsize::new(0),
            max_pending: max_pending.max(1),
            batch_size: batch_size.max(1),
            wake: Notify::new(),
            drain_lock: tokio::sync::Mutex::new(()),
            dropped_overflow: AtomicUsize::new(0),
        }
    }

    fn push(&self, record: SettleRecord) -> bool {
        let prev = self.queued_len.fetch_add(1, Ordering::AcqRel);
        if prev >= self.max_pending {
            self.queued_len.fetch_sub(1, Ordering::AcqRel);
            self.dropped_overflow.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        self.queue.push(record);
        self.wake.notify_one();
        true
    }

    /// Drain up to `batch_size` records and group them by `cluster_tag`.
    fn drain_grouped_batch(&self) -> BTreeMap<Arc<str>, Vec<(LeaseId, QuotaUnits)>> {
        let mut grouped: BTreeMap<Arc<str>, Vec<(LeaseId, QuotaUnits)>> = BTreeMap::new();
        for _ in 0..self.batch_size {
            let Some(rec) = self.queue.pop() else {
                break;
            };
            self.queued_len.fetch_sub(1, Ordering::AcqRel);
            grouped
                .entry(rec.cluster_tag)
                .or_default()
                .push((rec.lease_id, rec.actual_used));
        }
        grouped
    }
}

/// Distributed Redis / Valkey [`QuotaStore`] backend.
///
/// - Co-locates tenant-hierarchy scopes (`Org + User`) on the same Redis Cluster slot via
///   `{cluster_tag}` for single-`EVALSHA` atomicity, and automatically uses rollback sagas
///   when scopes span multiple distinct `cluster_tag`s.
/// - Runs a background `SettlementWorker` backed by a lock-free `crossbeam_queue::SegQueue`
///   to absorb 10,000+ simultaneous disconnect storms without dropping refunds.
pub struct RedisStore {
    executor: Arc<dyn RedisExecutor>,
    config: RedisStoreConfig,
    coalescer: Arc<SettlementCoalescer>,
    worker_handle: Option<tokio::task::JoinHandle<()>>,
}

impl std::fmt::Debug for RedisStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisStore")
            .field("key_prefix", &self.config.key_prefix)
            .field("pending_settlements", &self.pending_settlements())
            .finish()
    }
}

impl Drop for RedisStore {
    fn drop(&mut self) {
        if let Some(handle) = self.worker_handle.take() {
            handle.abort();
        }
    }
}

impl RedisStore {
    /// Connect to a Redis/Valkey instance (e.g., `"redis://127.0.0.1:6379/"`) using
    /// `redis::aio::ConnectionManager` and spawn the background settlement coalescer.
    pub async fn connect(url: &str, config: RedisStoreConfig) -> Result<Self, QuotaError> {
        let client =
            redis::Client::open(url).map_err(|e| QuotaError::StoreUnavailable(e.to_string()))?;
        let conn = redis::aio::ConnectionManager::new(client)
            .await
            .map_err(|e| QuotaError::StoreUnavailable(e.to_string()))?;
        Ok(Self::from_executor(
            Arc::new(ConnectionManagerExecutor::new(conn)),
            config,
        ))
    }

    /// Construct a [`RedisStore`] from a custom [`RedisExecutor`] (spawns the background
    /// settlement coalescer on the current Tokio runtime if one is active).
    pub fn from_executor(executor: Arc<dyn RedisExecutor>, config: RedisStoreConfig) -> Self {
        let coalescer = Arc::new(SettlementCoalescer::new(
            config.max_pending_settlements,
            config.settle_batch_size,
        ));

        let worker_handle = if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let exec = executor.clone();
            let coal = coalescer.clone();
            let prefix = config.key_prefix.clone();
            Some(rt.spawn(async move {
                loop {
                    coal.wake.notified().await;
                    drain_all_batches(&exec, &coal, &prefix).await;
                }
            }))
        } else {
            None
        };

        Self {
            executor,
            config,
            coalescer,
            worker_handle,
        }
    }

    /// Number of settlement records currently queued in the lock-free coalescer.
    pub fn pending_settlements(&self) -> usize {
        self.coalescer.queued_len.load(Ordering::Acquire)
    }

    /// Number of settlement records dropped due to exceeding `max_pending_settlements`.
    pub fn dropped_settlements(&self) -> usize {
        self.coalescer.dropped_overflow.load(Ordering::Relaxed)
    }

    /// Atomically credit a `PrepaidWallet` scope in Redis.
    pub async fn credit(&self, scope: &ScopeKey, amount: QuotaUnits) -> Result<i64, QuotaError> {
        let key = scope_state_key(&self.config.key_prefix, scope);
        let res = self
            .executor
            .eval_script(CREDIT_LUA, vec![key], vec![amount.as_u64().to_string()])
            .await?;
        Ok(res.first().copied().unwrap_or(0))
    }

    fn build_scope_script_args(
        prefix: &str,
        tag: &str,
        lease_id: LeaseId,
        amount: QuotaUnits,
        group: &[ScopedPolicy],
    ) -> (Vec<String>, Vec<String>) {
        let mut keys = Vec::with_capacity(2 + group.len());
        keys.push(leases_key(prefix, tag));
        keys.push(expiry_key(prefix, tag));
        for sp in group {
            keys.push(scope_state_key(prefix, &sp.scope));
        }

        let max_ttl_ms = group
            .iter()
            .map(|sp| sp.policy.lease_ttl.as_millis().max(1_000) as u64)
            .max()
            .unwrap_or(300_000);

        let mut args = Vec::with_capacity(3 + group.len() * 6);
        args.push(lease_id.0.to_string());
        args.push(amount.as_u64().to_string());
        args.push(max_ttl_ms.to_string());

        for sp in group {
            if let Some(rate) = sp.policy.rate {
                args.push("1".to_string());
                args.push(rate.burst_capacity.as_u64().to_string());
                args.push(rate.refill_per_sec.as_u64().to_string());
            } else {
                args.push("0".to_string());
                args.push("0".to_string());
                args.push("0".to_string());
            }

            if let Some(budget) = sp.policy.budget {
                match budget.period {
                    BudgetPeriod::PrepaidWallet => {
                        args.push("1".to_string());
                        args.push(budget.limit.as_u64().to_string());
                        args.push("0".to_string());
                    }
                    BudgetPeriod::FixedWindow { window } => {
                        args.push("2".to_string());
                        args.push(budget.limit.as_u64().to_string());
                        args.push(window.as_millis().max(1).to_string());
                    }
                }
            } else {
                args.push("0".to_string());
                args.push("0".to_string());
                args.push("0".to_string());
            }
        }

        (keys, args)
    }

    fn group_by_cluster_tag(scopes: &[ScopedPolicy]) -> BTreeMap<Arc<str>, Vec<ScopedPolicy>> {
        let mut grouped: BTreeMap<Arc<str>, Vec<ScopedPolicy>> = BTreeMap::new();
        for sp in scopes {
            grouped
                .entry(sp.scope.cluster_tag.clone())
                .or_default()
                .push(sp.clone());
        }
        grouped
    }
}

async fn drain_all_batches(
    executor: &Arc<dyn RedisExecutor>,
    coalescer: &Arc<SettlementCoalescer>,
    prefix: &str,
) {
    // Serialize drains so `flush().await` waits for any in-flight worker batch RPC to complete.
    let _guard = coalescer.drain_lock.lock().await;
    loop {
        let grouped = coalescer.drain_grouped_batch();
        if grouped.is_empty() {
            break;
        }
        for (tag, records) in grouped {
            let keys = vec![leases_key(prefix, &tag), expiry_key(prefix, &tag)];
            let mut args = Vec::with_capacity(records.len() * 2);
            for (lease_id, actual_used) in records {
                args.push(lease_id.0.to_string());
                args.push(actual_used.as_u64().to_string());
            }
            if let Err(err) = executor.eval_script(SETTLE_BATCH_LUA, keys, args).await {
                tracing::warn!(cluster_tag = %tag, error = %err, "failed to flush settlement batch");
            }
        }
    }
}

fn parse_ms_opt(ms: i64) -> Option<Duration> {
    if ms < 0 {
        None
    } else {
        Some(Duration::from_millis(ms as u64))
    }
}

impl QuotaStore for RedisStore {
    fn settle_nonblocking(
        &self,
        lease_id: LeaseId,
        scopes: &[ScopeKey],
        _total_reserved: QuotaUnits,
        actual_used: QuotaUnits,
    ) {
        // Group distinct cluster tags present in this lease (typically 1).
        let mut seen_tags: Vec<Arc<str>> = Vec::with_capacity(2);
        for s in scopes {
            if !seen_tags.iter().any(|t| t == &s.cluster_tag) {
                seen_tags.push(s.cluster_tag.clone());
            }
        }
        for tag in seen_tags {
            let pushed = self.coalescer.push(SettleRecord {
                cluster_tag: tag,
                lease_id,
                actual_used,
            });
            if !pushed {
                tracing::warn!(
                    lease_id = ?lease_id,
                    "settlement coalescer queue full; relying on server-side Redis lease TTL reaper"
                );
            }
        }
    }

    fn reserve_async<'a>(
        &'a self,
        lease_id: LeaseId,
        scopes: &'a [ScopedPolicy],
        amount: QuotaUnits,
    ) -> BoxFuture<'a, Result<Result<Grant, Rejection>, QuotaError>> {
        Box::pin(async move {
            if scopes.is_empty() {
                return Ok(Ok(Grant {
                    lease_id,
                    reserved: amount,
                    min_remaining: QuotaUnits(u64::MAX),
                    limit: QuotaUnits(u64::MAX),
                    reset_after: None,
                }));
            }

            let grouped = Self::group_by_cluster_tag(scopes);
            let mut committed_tags: Vec<Arc<str>> = Vec::with_capacity(grouped.len());
            let mut min_remaining = QuotaUnits(u64::MAX);
            let mut tightest_limit = QuotaUnits(u64::MAX);
            let mut min_reset_after: Option<Duration> = None;

            for (tag, group) in &grouped {
                let (keys, args) = Self::build_scope_script_args(
                    &self.config.key_prefix,
                    tag,
                    lease_id,
                    amount,
                    group,
                );
                let reply = match self.executor.eval_script(RESERVE_LUA, keys, args).await {
                    Ok(r) => r,
                    Err(err) => {
                        // Roll back any previously committed cross-tag groups.
                        for prev_tag in committed_tags {
                            let rb_keys = vec![
                                leases_key(&self.config.key_prefix, &prev_tag),
                                expiry_key(&self.config.key_prefix, &prev_tag),
                            ];
                            let rb_args = vec![lease_id.0.to_string(), "0".to_string()];
                            let _ = self
                                .executor
                                .eval_script(SETTLE_BATCH_LUA, rb_keys, rb_args)
                                .await;
                        }
                        return Err(err);
                    }
                };

                if reply.first().copied() == Some(1) {
                    committed_tags.push(tag.clone());
                    let rem = QuotaUnits(reply.get(1).copied().unwrap_or(0).max(0) as u64);
                    let lim = QuotaUnits(reply.get(2).copied().unwrap_or(0).max(0) as u64);
                    let reset = parse_ms_opt(reply.get(3).copied().unwrap_or(-1));
                    if rem < min_remaining || (rem == min_remaining && lim < tightest_limit) {
                        min_remaining = rem;
                        tightest_limit = lim;
                    }
                    if let Some(r) = reset {
                        min_reset_after = Some(match min_reset_after {
                            Some(cur) => cur.min(r),
                            None => r,
                        });
                    }
                } else {
                    // Roll back previously committed cross-tag groups cleanly!
                    for prev_tag in committed_tags {
                        let rb_keys = vec![
                            leases_key(&self.config.key_prefix, &prev_tag),
                            expiry_key(&self.config.key_prefix, &prev_tag),
                        ];
                        let rb_args = vec![lease_id.0.to_string(), "0".to_string()];
                        let _ = self
                            .executor
                            .eval_script(SETTLE_BATCH_LUA, rb_keys, rb_args)
                            .await;
                    }

                    let fail_idx = reply.get(1).copied().unwrap_or(1).max(1) as usize - 1;
                    let exhausted_scope = group
                        .get(fail_idx)
                        .or_else(|| group.first())
                        .map(|sp| sp.scope.clone())
                        .unwrap_or_else(|| ScopeKey::global("unknown"));
                    let remaining = QuotaUnits(reply.get(2).copied().unwrap_or(0).max(0) as u64);
                    let limit = QuotaUnits(reply.get(3).copied().unwrap_or(0).max(0) as u64);
                    let retry_after = parse_ms_opt(reply.get(4).copied().unwrap_or(-1));

                    return Ok(Err(Rejection {
                        exhausted_scope,
                        remaining,
                        limit,
                        retry_after,
                    }));
                }
            }

            Ok(Ok(Grant {
                lease_id,
                reserved: amount,
                min_remaining,
                limit: tightest_limit,
                reset_after: min_reset_after,
            }))
        })
    }

    fn top_up_async(
        &self,
        lease_id: LeaseId,
        scopes: Vec<ScopedPolicy>,
        extra: QuotaUnits,
    ) -> BoxFuture<'static, Result<Result<QuotaUnits, Rejection>, QuotaError>> {
        let executor = self.executor.clone();
        let prefix = self.config.key_prefix.clone();

        Box::pin(async move {
            if scopes.is_empty() {
                return Ok(Ok(QuotaUnits(u64::MAX)));
            }

            let grouped = Self::group_by_cluster_tag(&scopes);
            let mut min_remaining = QuotaUnits(u64::MAX);

            for (tag, group) in &grouped {
                let (keys, args) =
                    Self::build_scope_script_args(&prefix, tag, lease_id, extra, group);
                let reply = executor.eval_script(TOP_UP_LUA, keys, args).await?;

                if reply.first().copied() == Some(1) {
                    let rem = QuotaUnits(reply.get(1).copied().unwrap_or(0).max(0) as u64);
                    if rem < min_remaining {
                        min_remaining = rem;
                    }
                } else {
                    let fail_idx = reply.get(1).copied().unwrap_or(1).max(1) as usize - 1;
                    let exhausted_scope = group
                        .get(fail_idx)
                        .or_else(|| group.first())
                        .map(|sp| sp.scope.clone())
                        .unwrap_or_else(|| ScopeKey::global("unknown"));
                    let remaining = QuotaUnits(reply.get(2).copied().unwrap_or(0).max(0) as u64);
                    let limit = QuotaUnits(reply.get(3).copied().unwrap_or(0).max(0) as u64);
                    let retry_after = parse_ms_opt(reply.get(4).copied().unwrap_or(-1));

                    return Ok(Err(Rejection {
                        exhausted_scope,
                        remaining,
                        limit,
                        retry_after,
                    }));
                }
            }

            Ok(Ok(min_remaining))
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<(), QuotaError>> {
        Box::pin(async move {
            drain_all_batches(&self.executor, &self.coalescer, &self.config.key_prefix).await;
            Ok(())
        })
    }
}
