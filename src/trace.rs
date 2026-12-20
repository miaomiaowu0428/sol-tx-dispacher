//! 买入发送链路追踪（业务 → sendapi → sender）。
//!
//! `SendTrace` 通过 `SendContext.trace` 随发送上下文一路下传；各层只负责在
//! 自己的位置打时间点，不改发送 API 的参数签名。时钟可注入：生产用单调系统时钟，
//! 离线测试用 `ManualClock` 填入虚构时间。
//!
//! 所有耗时都保留原始 `Duration`，不做毫秒整数截断；展示时用 `{:?}`。
//! 这里不依赖 `pumpswap-snipe` 或钉钉，只保存中性的发送事实。

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;

/// 进程级单调时钟起点。用于把不同 `Instant` 统一换算成同一时间轴上的 `Duration`。
static SYSTEM_ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

/// 当前进程单调时钟（自进程内首次使用起算，保留原始精度）。
pub fn system_now() -> Duration {
    SYSTEM_ORIGIN.elapsed()
}

/// 在进程启动时主动初始化单调时钟起点。
///
/// 如果不先调用它，`SYSTEM_ORIGIN` 会拖到**第一条 trace 创建时**才初始化；
/// 此时信号接收时刻早于 origin，`received_at()` 会饱和成 0，导致第一条
/// 通知里的 `信号→触发` 变成几百 ns。启动期调一次即可避免。
pub fn init_system_clock() {
    let _ = *SYSTEM_ORIGIN;
}

/// 把 `Instant` 换算成同一个单调时钟口径的 `Duration`（早于起点时饱和为 0）。
pub fn instant_to_system(t: Instant) -> Duration {
    if t >= *SYSTEM_ORIGIN {
        t.duration_since(*SYSTEM_ORIGIN)
    } else {
        Duration::ZERO
    }
}

/// 由“当前时刻 - 信号已过去的时间”反推信号接收时刻。
pub fn received_at(since_receive: Duration) -> Duration {
    system_now().saturating_sub(since_receive)
}

/// 时间源：生产用系统单调时钟，测试用可手动推进的时钟。
pub trait Clock: Send + Sync {
    fn now(&self) -> Duration;
}

/// 生产时钟：返回进程级单调时间。
#[derive(Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        system_now()
    }
}

/// 测试用可手动推进时钟。
#[derive(Default)]
pub struct ManualClock {
    now_ns: AtomicU64,
}

impl ManualClock {
    /// 以“毫秒”为参数初始化（测试方便）。
    pub fn new(now_ms: u64) -> Self {
        Self {
            now_ns: AtomicU64::new(now_ms.saturating_mul(1_000_000)),
        }
    }

    /// 直接用 `Duration` 初始化，保留原始精度。
    pub fn new_duration(now: Duration) -> Self {
        Self {
            now_ns: AtomicU64::new(now.as_nanos().min(u64::MAX as u128) as u64),
        }
    }

    /// 以毫秒设置（测试方便）。
    pub fn set_ms(&self, now_ms: u64) {
        self.now_ns
            .store(now_ms.saturating_mul(1_000_000), std::sync::atomic::Ordering::SeqCst);
    }

    /// 以毫秒推进（测试方便）。
    pub fn advance_ms(&self, delta_ms: u64) {
        self.now_ns
            .fetch_add(delta_ms.saturating_mul(1_000_000), std::sync::atomic::Ordering::SeqCst);
    }

    pub fn advance(&self, delta: Duration) {
        self.now_ns.fetch_add(
            delta.as_nanos().min(u64::MAX as u128) as u64,
            std::sync::atomic::Ordering::SeqCst,
        );
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        Duration::from_nanos(self.now_ns.load(std::sync::atomic::Ordering::SeqCst))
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

/// 单个签名对应的发送计时（保留原始 `Duration`）。
#[derive(Clone, Debug, Default)]
pub struct SigTiming {
    pub build: Option<Duration>,
    pub send: Option<Duration>,
    pub send_finished_at: Option<Duration>,
    /// 构建/发送这笔签名对应的平台名（用于区分不同通道的 send 耗时）。
    pub platform: Option<String>,
    /// 本次交易设置的计算单元上限。
    pub cu_limit: Option<u32>,
    /// 链上确认回来的总 CU 消耗（失败交易也可能有）。
    pub cu_consumed: Option<u64>,
    /// send 耗时的来源：HTTP body 被取走（`http`）还是整个 `send_tx` 的兜底（`fallback`）。
    pub send_source: Option<SendSource>,
}

/// 一次 send 耗时的计时来源。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendSource {
    /// HTTP 请求 body 最后一帧被 hyper 取走；不等响应。
    HttpBody,
    /// QUIC 等通道：字节 + FIN 已交给传输层（`SendTimer::mark_sent`）；不等响应。
    Transport,
    /// 没有触发通道打点：整个 `send_tx` future 的耗时（含等待响应）。
    Fallback,
}

impl From<sol_tx_send::http_timing::SendTimingSource> for SendSource {
    fn from(source: sol_tx_send::http_timing::SendTimingSource) -> Self {
        match source {
            sol_tx_send::http_timing::SendTimingSource::HttpBody => Self::HttpBody,
            sol_tx_send::http_timing::SendTimingSource::Transport => Self::Transport,
        }
    }
}

impl std::fmt::Display for SendSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::HttpBody => "http",
            Self::Transport => "transport",
            Self::Fallback => "fallback",
        })
    }
}

struct TraceInner {
    meta: TraceMeta,
    clock: Arc<dyn Clock>,
    received_at: Duration,
    /// trace 创建时刻（策略检查完成、进入买入准备/发送的时刻）。
    trigger_at: Duration,
    sendapi_enter: OnceLock<Duration>,
    result_at: OnceLock<Duration>,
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
    /// 使用系统单调时钟构造；`received_at` 由调用方给出（和 `clock.now()` 同一口径）。
    pub fn new(meta: TraceMeta, received_at: Duration) -> Self {
        Self::new_with_clock(meta, Arc::new(SystemClock), received_at)
    }

    /// 使用系统单调时钟，以“现在”为信号接收时刻。
    pub fn new_now(meta: TraceMeta) -> Self {
        let now = system_now();
        Self::new(meta, now)
    }

    /// 使用自定义时钟（测试 / 离线环境）。
    pub fn new_with_clock(meta: TraceMeta, clock: Arc<dyn Clock>, received_at: Duration) -> Self {
        let trigger_at = clock.now();
        Self(Arc::new(TraceInner {
            meta,
            clock,
            received_at,
            trigger_at,
            sendapi_enter: OnceLock::new(),
            result_at: OnceLock::new(),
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

    pub fn received_at(&self) -> Duration {
        self.0.received_at
    }

    /// sendapi 入口打点（第一次调用生效）。
    pub fn mark_sendapi_enter(&self) {
        let now = self.0.clock.now();
        let _ = self.0.sendapi_enter.set(now);
    }

    pub fn sendapi_enter(&self) -> Option<Duration> {
        self.0.sendapi_enter.get().copied()
    }

    /// 记录某笔 build 的耗时。
    pub fn record_build(&self, sig: Signature, elapsed: Duration) {
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(sig).or_default().build = Some(elapsed);
    }

    /// 记录这笔签名对应的发送平台。
    pub fn record_platform(&self, sig: Signature, platform: impl Into<String>) {
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(sig).or_default().platform = Some(platform.into());
    }

    /// 记录这笔交易实际设置的计算单元上限。
    pub fn record_cu_limit(&self, sig: Signature, cu_limit: u32) {
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(sig).or_default().cu_limit = Some(cu_limit);
    }

    /// 记录链上确认回来的总 CU 消耗。
    pub fn record_cu_consumed(&self, sig: Signature, consumed: Option<u64>) {
        if let Some(v) = consumed {
            let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
            map.entry(sig).or_default().cu_consumed = Some(v);
        }
    }

    /// 记录某笔 send 的耗时，并记下发送完成时刻（用于 confirm 耗时）。
    ///
    /// 通常是 HTTP body 最后一帧被取走时的回调。同一签名可能被多个入口/多遍
    /// 投递（如 Astralane endpoint fanout、Harmonic 重复投递），这些回调会并发
    /// 到达；**保留最早的一次**才代表这笔真正交出去的最短时间，不能用后到者的
    /// 耗时覆盖。
    pub fn record_send(&self, sig: Signature, elapsed: Duration, source: SendSource) {
        let finished = self.0.clock.now();
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(sig).or_default();
        let should_replace = match (entry.send, entry.send_source) {
            (None, _) => true,
            // 兜底值只能被通道打点（HTTP body / 传输层）覆盖。
            (Some(_), Some(SendSource::Fallback)) => true,
            (Some(old), _) => elapsed < old,
        };
        if should_replace {
            entry.send = Some(elapsed);
            entry.send_finished_at = Some(finished);
            entry.send_source = Some(source);
        }
    }

    /// 只在尚无 send 计时时写入（非 HTTP 通道的兜底耗时）。
    pub fn record_send_if_absent(&self, sig: Signature, elapsed: Duration) {
        let finished = self.0.clock.now();
        let mut map = self.0.per_sig.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(sig).or_default();
        if entry.send.is_none() {
            entry.send = Some(elapsed);
            entry.send_finished_at = Some(finished);
            entry.send_source = Some(SendSource::Fallback);
        }
    }

    /// 记录发送结果返回时刻；若有成交签名一并记下。
    pub fn finish(&self, landed_sig: Option<Signature>) {
        let now = self.0.clock.now();
        let _ = self.0.result_at.set(now);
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

        let sendapi_enter = self.0.sendapi_enter.get().copied();
        let result_at = self.0.result_at.get().copied();
        BuyTiming {
            signal_received_at: self.0.received_at,
            trigger_at: self.0.trigger_at,
            sendapi_enter,
            receive_to_trigger: Some(self.0.trigger_at.saturating_sub(self.0.received_at)),
            trigger_to_sendapi: sendapi_enter.map(|enter| enter.saturating_sub(self.0.trigger_at)),
            receive_to_sendapi: sendapi_enter.map(|enter| enter.saturating_sub(self.0.received_at)),
            build: timing.build,
            send: timing.send,
            send_source: timing.send_source,
            platform: timing.platform,
            cu_limit: timing.cu_limit,
            cu_consumed: timing.cu_consumed,
            result_at,
            confirm: match (timing.send_finished_at, result_at) {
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

/// 通知 / 日志展示用的时间快照（保留原始 `Duration`）。
#[derive(Clone, Debug, Default)]
pub struct BuyTiming {
    pub signal_received_at: Duration,
    /// trace 创建时刻（策略条件检查完成、买入准备开始附近）。
    pub trigger_at: Duration,
    pub sendapi_enter: Option<Duration>,
    /// 信号接收 → trace 创建（包含解码/排队/策略检查）。
    pub receive_to_trigger: Option<Duration>,
    /// trace 创建 → 调用 sendapi（买入准备、建指令、上下文等）。
    pub trigger_to_sendapi: Option<Duration>,
    /// 信号接收 → 调用 sendapi
    pub receive_to_sendapi: Option<Duration>,
    /// build / 签名耗时
    pub build: Option<Duration>,
    /// 真正发送耗时（HTTP body 被取走 / 非 HTTP 的 send_tx 调用）
    pub send: Option<Duration>,
    /// send 耗时来自 HTTP body hook 还是兜底的整个 send_tx。
    pub send_source: Option<SendSource>,
    /// 构建/发送这笔签名对应的平台名。
    pub platform: Option<String>,
    /// 这笔交易的 compute_unit_limit 设置。
    pub cu_limit: Option<u32>,
    /// 链上确认回来的总 CU 消耗。
    pub cu_consumed: Option<u64>,
    /// sendapi 返回结果时刻
    pub result_at: Option<Duration>,
    /// 发送完成 → 确认结果
    pub confirm: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct TraceSnapshot {
    pub meta: TraceMeta,
    pub landed_sig: Signature,
    pub timing: BuyTiming,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace_at(now_ms: u64) -> SendTrace {
        SendTrace::new_with_clock(
            TraceMeta {
                strategy: "test".into(),
                tag: "test".into(),
                signal_sig: Signature::default(),
                signal_source: SignalSource::Shred,
                memo_tag: "memo".into(),
                mint: None,
            },
            Arc::new(ManualClock::new(now_ms)),
            Duration::from_millis(now_ms),
        )
    }

    #[test]
    fn record_send_keeps_the_earliest_fanout_callback() {
        let trace = trace_at(1_000);
        let sig = Signature::default();
        trace.record_send(sig, Duration::from_millis(40), SendSource::HttpBody);
        trace.record_send(sig, Duration::from_millis(20), SendSource::HttpBody);
        trace.record_send(sig, Duration::from_millis(30), SendSource::HttpBody);

        let timing = trace.timing_for(sig);
        assert_eq!(timing.send, Some(Duration::from_millis(20)));
        assert_eq!(timing.send_source, Some(SendSource::HttpBody));
    }

    #[test]
    fn http_callback_replaces_fallback_even_if_it_is_slower() {
        let trace = trace_at(1_000);
        let sig = Signature::default();
        trace.record_send_if_absent(sig, Duration::from_millis(5));
        assert_eq!(trace.timing_for(sig).send_source, Some(SendSource::Fallback));

        trace.record_send(sig, Duration::from_millis(20), SendSource::HttpBody);
        let timing = trace.timing_for(sig);
        assert_eq!(timing.send, Some(Duration::from_millis(20)));
        assert_eq!(timing.send_source, Some(SendSource::HttpBody));
    }

    #[test]
    fn transport_callback_replaces_fallback_and_keeps_source() {
        let trace = trace_at(1_000);
        let sig = Signature::default();
        trace.record_send_if_absent(sig, Duration::from_millis(5));
        assert_eq!(trace.timing_for(sig).send_source, Some(SendSource::Fallback));

        trace.record_send(sig, Duration::from_millis(20), SendSource::Transport);
        let timing = trace.timing_for(sig);
        assert_eq!(timing.send, Some(Duration::from_millis(20)));
        assert_eq!(timing.send_source, Some(SendSource::Transport));
    }
}
