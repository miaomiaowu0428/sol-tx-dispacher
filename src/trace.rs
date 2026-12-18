//! 买入发送链路追踪（业务 → sendapi → sender）。
//!
//! `SendTrace` 通过 `SendContext.trace` 随发送上下文一路下传；各层只负责在
//! 自己的位置打时间点，不改发送 API 的参数签名。时钟可注入：生产用单调系统时钟，
//! 离线测试用 `ManualClock` 填入虚构时间。
//!
//! 这里不依赖 `pumpswap-snipe` 或钉钉，只保存中性的发送事实。

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;

/// 进程级单调时钟起点。用于把不同 `Instant` 统一换算成毫秒数。
static SYSTEM_ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

/// 当前进程单调时钟（毫秒，自进程内首次使用起算）。
pub fn system_now_ms() -> u64 {
    SYSTEM_ORIGIN.elapsed().as_millis() as u64
}

/// 把 `Instant` 换算成同一个单调时钟口径的毫秒（早于起点时饱和为 0）。
pub fn instant_to_system_ms(t: Instant) -> u64 {
    if t >= *SYSTEM_ORIGIN {
        t.duration_since(*SYSTEM_ORIGIN).as_millis() as u64
    } else {
        0
    }
}

/// 由“当前时刻 + 信号已过去的时间”反推信号接收时刻（毫秒）。
///
/// 业务侧若只有 `ctx.now`（`Instant`）和 `ctx.now.elapsed()`，用这个函数即可
/// 避免依赖进程起点的初始化时机。
pub fn received_at_ms(since_receive: Duration) -> u64 {
    system_now_ms().saturating_sub(since_receive.as_millis() as u64)
}

/// 时间源：生产用系统单调时钟，测试用可手动推进的时钟。
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// 生产时钟：返回进程级单调毫秒。
#[derive(Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        system_now_ms()
    }
}

/// 测试用可手动推进时钟。
#[derive(Default)]
pub struct ManualClock {
    now_ms: std::sync::atomic::AtomicU64,
}

impl ManualClock {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ms: std::sync::atomic::AtomicU64::new(now_ms),
        }
    }

    pub fn set(&self, now_ms: u64) {
        self.now_ms.store(now_ms, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn advance(&self, delta_ms: u64) {
        self.now_ms.fetch_add(delta_ms, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now_ms.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// 信号来源。现有 dispatcher 的 `Origin` 有 shred / grpc / preconfirm 三种，
/// 这里保留第三种以便不丢信息；需求口径的展示主要是 shred / grpc。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalSource {
    Shred,
    Grpc,
    PreConfirm,
}

impl SignalSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shred => "shred",
            Self::Grpc => "grpc",
            Self::PreConfirm => "preconfirm",
        }
    }
}

impl std::fmt::Display for SignalSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 业务元数据：创建 trace 时一次性给出，之后只读。
#[derive(Clone, Debug)]
pub struct TraceMeta {
    /// 策略名（例如 closedoor85 / strategy_rule / profile name）
    pub strategy: String,
    /// 策略 tag（日志 / 通知前缀）
    pub tag: String,
    /// 触发这条买入的信号交易签名
    pub signal_sig: Signature,
    /// 信号来源 shred / grpc
    pub signal_source: SignalSource,
    /// 本机 MEMO_TAG（链上 memo 里实际写出的基础标签）
    pub memo_tag: String,
    /// 可选：本次买入的 mint
    pub mint: Option<Pubkey>,
}

/// 单个签名对应的发送计时。
#[derive(Clone, Debug, Default)]
pub struct SigTiming {
    pub build_ms: Option<u64>,
    pub send_ms: Option<u64>,
    pub send_finished_at_ms: Option<u64>,
}

struct TraceInner {
    meta: TraceMeta,
    clock: Arc<dyn Clock>,
    received_at_ms: u64,
    sendapi_enter_ms: OnceLock<u64>,
    result_at_ms: OnceLock<u64>,
    landed_sig: Mutex<Option<Signature>>,
    per_sig: Mutex<HashMap<Signature, SigTiming>>,
}

/// 一次买入尝试的追踪对象。clone 后共享同一份内部状态。
#[derive(Clone)]
pub struct SendTrace(Arc<TraceInner>);

impl std::fmt::Debug for SendTrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SendTrace")
            .field("strategy", &self.0.meta.strategy)
            .field("tag", &self.0.meta.tag)
            .field("signal_sig", &self.0.meta.signal_sig)
            .field("source", &self.0.meta.signal_source)
            .finish()
    }
}

impl SendTrace {
    /// 使用系统单调时钟构造；`received_at_ms` 由调用方给出（可以和 `clock.now_ms()` 同一口径）。
    pub fn new(meta: TraceMeta, received_at_ms: u64) -> Self {
        Self::new_with_clock(meta, Arc::new(SystemClock), received_at_ms)
    }

    /// 使用系统单调时钟，以“现在”为信号接收时刻。
    pub fn new_now(meta: TraceMeta) -> Self {
        let now = system_now_ms();
        Self::new(meta, now)
    }

    /// 使用自定义时钟（测试 / 离线环境）。
    pub fn new_with_clock(meta: TraceMeta, clock: Arc<dyn Clock>, received_at_ms: u64) -> Self {
        Self(Arc::new(TraceInner {
            meta,
            clock,
            received_at_ms,
            sendapi_enter_ms: OnceLock::new(),
            result_at_ms: OnceLock::new(),
            landed_sig: Mutex::new(None),
            per_sig: Mutex::new(HashMap::new()),
        }))
    }

    pub fn meta(&self) -> &TraceMeta {
        &self.0.meta
    }

    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.0.clock
    }

    pub fn received_at_ms(&self) -> u64 {
        self.0.received_at_ms
    }

    /// sendapi 入口打点（第一次调用生效）。
    pub fn mark_sendapi_enter(&self) {
        let now = self.0.clock.now_ms();
        let _ = self.0.sendapi_enter_ms.set(now);
    }

    pub fn sendapi_enter_ms(&self) -> Option<u64> {
        self.0.sendapi_enter_ms.get().copied()
    }

    /// 记录某笔 build 的耗时（毫秒）。
    pub fn record_build_ms(&self, sig: Signature, ms: u64) {
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(sig).or_default().build_ms = Some(ms);
    }

    pub fn record_build_elapsed(&self, sig: Signature, elapsed: Duration) {
        self.record_build_ms(sig, elapsed.as_millis() as u64);
    }

    /// 记录某笔 send 的耗时（毫秒），并记下发送完成时刻（用于 confirm 耗时）。
    /// 通常由 HTTP body 的“最后一帧被取走”回调调用，覆盖 fallback 值。
    pub fn record_send_ms(&self, sig: Signature, ms: u64) {
        let finished = self.0.clock.now_ms();
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(sig).or_default();
        entry.send_ms = Some(ms);
        entry.send_finished_at_ms = Some(finished);
    }

    pub fn record_send_elapsed(&self, sig: Signature, elapsed: Duration) {
        self.record_send_ms(sig, elapsed.as_millis() as u64);
    }

    /// 只在尚无 send 计时时写入（非 HTTP 通道的兜底耗时）。
    pub fn record_send_ms_if_absent(&self, sig: Signature, ms: u64) {
        let finished = self.0.clock.now_ms();
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(sig).or_default();
        if entry.send_ms.is_none() {
            entry.send_ms = Some(ms);
            entry.send_finished_at_ms = Some(finished);
        }
    }

    pub fn record_send_elapsed_if_absent(&self, sig: Signature, elapsed: Duration) {
        self.record_send_ms_if_absent(sig, elapsed.as_millis() as u64);
    }

    /// 记录发送结果返回时刻；若有成交签名一并记下。
    pub fn finish(&self, landed_sig: Option<Signature>) {
        let now = self.0.clock.now_ms();
        let _ = self.0.result_at_ms.set(now);
        if let Some(sig) = landed_sig {
            *self.0.landed_sig.lock().unwrap_or_else(|e| e.into_inner()) = Some(sig);
        }
    }

    pub fn landed_sig(&self) -> Option<Signature> {
        *self.0.landed_sig.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn timing_for(&self, sig: Signature) -> BuyTiming {
        let per_sig = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        let timing = per_sig.get(&sig).cloned().unwrap_or_default();
        drop(per_sig);

        let sendapi_enter_ms = self.0.sendapi_enter_ms.get().copied();
        let result_at_ms = self.0.result_at_ms.get().copied();
        BuyTiming {
            signal_received_at_ms: self.0.received_at_ms,
            sendapi_enter_ms,
            receive_to_sendapi_ms: sendapi_enter_ms
                .map(|enter| enter.saturating_sub(self.0.received_at_ms)),
            build_ms: timing.build_ms,
            send_ms: timing.send_ms,
            result_at_ms,
            confirm_ms: match (timing.send_finished_at_ms, result_at_ms) {
                (Some(finished), Some(result)) => Some(result.saturating_sub(finished)),
                _ => None,
            },
        }
    }

    pub fn snapshot_for(&self, sig: Signature) -> TraceSnapshot {
        TraceSnapshot {
            meta: self.0.meta.clone(),
            landed_sig: sig,
            timing: self.timing_for(sig),
        }
    }

    /// 以已记录的成交签名为准的快照；还没成交则返回 None。
    pub fn snapshot_landed(&self) -> Option<TraceSnapshot> {
        let sig = self.landed_sig()?;
        Some(self.snapshot_for(sig))
    }
}

/// 通知 / 日志展示用的时间快照（毫秒）。
#[derive(Clone, Debug, Default)]
pub struct BuyTiming {
    pub signal_received_at_ms: u64,
    pub sendapi_enter_ms: Option<u64>,
    /// 信号接收 → 调用 sendapi
    pub receive_to_sendapi_ms: Option<u64>,
    /// build / 签名耗时
    pub build_ms: Option<u64>,
    /// 真正发送耗时（HTTP body 被取走 / 非 HTTP 的 send_tx 调用）
    pub send_ms: Option<u64>,
    /// sendapi 返回结果时刻
    pub result_at_ms: Option<u64>,
    /// 发送完成 → 确认结果
    pub confirm_ms: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct TraceSnapshot {
    pub meta: TraceMeta,
    pub landed_sig: Signature,
    pub timing: BuyTiming,
}
