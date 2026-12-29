//! 两种发送策略。
//!
//! - `harmonic_mode` : Harmonic 直发（不加 tip）+ Astralane/Temporal 带 90% tip
//! - `fallback_mode` : 全量平台，三个宏按各平台特性自由组合
//!
//! # Temporal 注入点
//!
//! **Temporal 只在 Harmonic 出块场景**（[`SendRoute::Harmonic`]：`harmonic_mode` /
//! `harmonic_mode_v1` / `tip_only_harmonic`）吃调用方指定的 tip；其余所有场景
//! （Jito / Fallback / P2pTurbo / TipOnly / cheap）一律只给**平台最低 tip**
//! （见 [`TEMPORAL_TIP_NON_HARMONIC`] / [`TEMPORAL_TIP_FLOOR_NON_HARMONIC`]）。

use crate::{
    CostConfig, CostTxConfig, SendContext, SendRoute, TipStrategy, TxDispacher, fire::fire_client, fire::fire_v1_client,
    fire::spawn_fire_v1_client,
};
use grpc_client::TransactionFormat;
use hashbrown::HashSet;
use nonce_cache::{TxConfirmError, confirm_tx, tx_result_channel};
use sol_slot_leader::SlotOracle;
use sol_tx_send::platform_clients::{BuildTx, V1TxConfig};
use solana_sdk::{instruction::Instruction, signature::Signature};
use std::sync::{Arc, LazyLock, Mutex};

/// 通用 memo 标签，来源于环境变量 MEMO_TAG，默认 "default"
pub static MEMO_TAG: LazyLock<String> = LazyLock::new(|| std::env::var("MEMO_TAG").unwrap_or_else(|_| "default".to_string()));

/// **Harmonic 每笔交易重复投递的次数**。
///
/// # 为什么 > 1
///
/// 策略组经验：Harmonic 单次投递**不稳定**（可能丢包）。
/// 同一笔交易重复投递可显著提高上链率。
///
/// # 为什么重复投递是安全的
///
/// 交易走 **nonce**（`SendContext` 固定 nonce account），且每次都从同一份
/// `ixs` + 同一个 `hash_param` 构建 ⇒ **字节完全相同 ⇒ 签名完全相同**。
/// 链上对同一签名只接受一次（其余按 `AlreadyProcessed` 丢弃），
/// 因此**只会成功上链一次、只付一次费**，不会重复扣款。
///
/// ⚠️ 重复投递的签名相同，`sigs` 集合只会保留 1 项；实际投递次数以
/// `[fire]` / `[par]` 的每平台日志为准（每次都会单独打印）。
pub const HARMONIC_FIRE_TIMES: usize = 3;

pub(crate) async fn dispatch<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    route: SendRoute,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let result = match route {
        SendRoute::Harmonic => harmonic_mode(d, ixs, ctx, tip_strategy, cu, gbx, timeout_secs).await,
        SendRoute::Jito => jito_mode(d, ixs, ctx, tip_strategy, cu, gbx, timeout_secs).await,
        // P2pTurbo = Fallback 全平台广播 + 追加 Syncro 通道
        SendRoute::P2pTurbo => fallback_mode(d, ixs, ctx, tip_strategy, cu, timeout_secs, true, gbx).await,
        SendRoute::Fallback => fallback_mode(d, ixs, ctx, tip_strategy, cu, timeout_secs, false, gbx).await,
        SendRoute::TipOnly => tip_only_auto(d, ixs, ctx, tip_strategy, cu, gbx, timeout_secs).await,
    };
    result.map_err(|e| anyhow::Error::from(e).context("send failed"))
}

// ── dispatch_with_cost ────────────────────────────────────────────────────────

/// 单预算竞价分发——把 `CostConfig` 展开为两个 tip 值 + 一个 cu_price，按平台性质
/// 分别喂给「带 cu_price 那笔」和「纯 tip 那笔」，然后走 route → mode 分发。
///
/// 为什么不能纯转接给 `dispatch`：`dispatch` 只接受一个 `tip_strategy`，无法同时表达
/// cost 语义需要的**两个 tip 值**——
/// - **低 tip 比例**（`tip_rate`）：给带 cu_price 那笔做保底（替代 fallback 里写死的 1.05）；
/// - **高 tip 绝对值**（`cost_amount`）：给纯 tip / no_price 那笔。
///
/// 若把 `cost` 一刀切转成 `Absolute(cost_amount)` 传给 `dispatch`，带 price 那笔会拿不到
/// `tip_rate`（被写死 1.05 挡住），`tip_rate` 字段形同虚设。故 Fallback 用全新
/// `fallback_cost_mode` 显式区分两值；Harmonic/Jito/TipOnly 本就单 tip 语义，复用原 mode
/// 并把 `Absolute(cost_amount)` 作为其 tip 预算。
pub(crate) async fn dispatch_with_cost<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    route: SendRoute,
    config: CostConfig,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let result = match route {
        SendRoute::Fallback => fallback_cost_mode(d, ixs, ctx, config, timeout_secs, false, gbx).await,
        // P2pTurbo = Fallback cost 双发 + 追加 Syncro 通道
        SendRoute::P2pTurbo => fallback_cost_mode(d, ixs, ctx, config, timeout_secs, true, gbx).await,
        // Harmonic / Jito / TipOnly：单 tip 语义，cost 全额作为 tip 预算，
        // cu_limit 透传、无 cu_price（Harmonic 主体内部会把 tip 转 cu_price）。
        SendRoute::Harmonic => {
            harmonic_mode(
                d,
                ixs,
                ctx,
                Some(TipStrategy::Absolute(config.cost_amount)),
                (Some(config.cu_limit), None),
                gbx,
                timeout_secs,
            )
            .await
        }
        SendRoute::Jito => {
            jito_mode(
                d,
                ixs,
                ctx,
                Some(TipStrategy::Absolute(config.cost_amount)),
                (Some(config.cu_limit), None),
                gbx,
                timeout_secs,
            )
            .await
        }
        SendRoute::TipOnly => {
            tip_only_auto(
                d,
                ixs,
                ctx,
                Some(TipStrategy::Absolute(config.cost_amount)),
                (Some(config.cu_limit), None),
                gbx,
                timeout_secs,
            )
            .await
        }
    };
    result.map_err(|e| anyhow::Error::from(e).context("send_with_cost failed"))
}

// ── 内部辅助 ──────────────────────────────────────────────────────────────────

/// `Option<TipStrategy>` → `Option<u64>`。
/// `None` 掉头返回 `None`，让 `fire_client` 走平台默认。
/// `Some` 时取 `max(strategy_output, platform_min × 1.02)`，保证至少比最低价高 2%。
#[inline]
/// 把 tip 策略在**某个平台**上落地为 lamports（竞价通道用）。
///
/// - [`TipStrategy::Exact`]（`FixedTip` 的严格值）→ **原样返回 `n`**，不抬价。
/// - `Absolute` / `Ratio` → `max(strategy 值, 平台最低 × 1.02)`，即「至少比平台门槛高 2%」，
///   防止带价那笔因 tip 不足被平台丢弃（既定语义，不动）。
fn opt_tip(strategy: Option<TipStrategy>, platform_min: u64) -> Option<u64> {
    strategy.map(|s| match s {
        TipStrategy::Exact(n) => n,
        other => {
            let floor = (platform_min as f64 * 1.02) as u64;
            other.compute(platform_min).max(floor)
        }
    })
}

/// TipOnly 路由下**每个平台**实际写入的 tip（`tip_only_auto_v1` / `fire_all_parallel_v1` 用）。
///
/// - [`TipStrategy::Exact`]（`FixedTip` 的严格值）→ **原样 `n`**，不抬到平台门槛。
/// - `Absolute` / `Ratio` → `max(strategy 值, 平台最低)`（tip-only 路径的既定口径）。
/// - `None` → `max(5_000, 平台最低)`（保持原默认）。
fn tip_only_tip(strategy: Option<TipStrategy>, platform_min: u64) -> u64 {
    /// 原 `min_tip_floor` 在 `tip_strategy = None` 时的默认值
    const NONE_FLOOR: u64 = 5_000;

    match strategy {
        Some(TipStrategy::Exact(n)) => n,
        Some(s) => s.compute(0).max(platform_min),
        None => NONE_FLOOR.max(platform_min),
    }
}

/// 等待一批并行 build 任务，收集成功 build 出来的签名。
///
/// 任务内部只做 build + 提交发送任务，所以这里的 await 不会等 HTTP 响应。
async fn join_v1_builds(handles: Vec<tokio::task::JoinHandle<Option<Signature>>>, sigs: &mut HashSet<Signature>) {
    for h in handles {
        match h.await {
            Ok(Some(sig)) => {
                sigs.insert(sig);
            }
            Ok(None) => {}
            Err(e) => log::error!("[par-v1] build task join failed: {e}"),
        }
    }
}

// ── Temporal 注入点 ───────────────────────────────────────────────────────────

/// **非 Harmonic 场景**下给 Temporal 的 tip 策略：`None` → `fire_client` 不写 tip 值，
/// 由平台自己折成最低 tip（`Temporal::get_min_tip_amount()` = 0.001 SOL）。
///
/// 即：**Temporal 只在 Harmonic 出块场景**吃调用方指定的 tip，其他场景一律平台最低。
#[cfg(feature = "temporal")]
const TEMPORAL_TIP_NON_HARMONIC: Option<TipStrategy> = None;

/// 同上，用于以 `u64` floor 表达的路径：`0` 与平台最低取 `max` 后就是平台最低。
#[cfg(feature = "temporal")]
const TEMPORAL_TIP_FLOOR_NON_HARMONIC: u64 = 0;

// ── harmonic_mode ─────────────────────────────────────────────────────────────

async fn harmonic_mode<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let cu_no_price = (cu.0, None);

    // AstralaneQuic / Temporal 用 tip_strategy × 0.9
    let tip_09 = tip_strategy.map(|s| s.scaled(0.9));

    macro_rules! fire_no_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // Harmonic：将 tip_strategy 转为 cu_price（Harmonic 竞价 = priority fee，无需 SOL 转账）
    //
    // 公式：cu_price (micro-lamports/CU) = tip_lamports × 1_000_000 / cu_limit
    // 外界只管传 tip_strategy，此处偷偷做转换，对调用方透明。
    // HarmonicBlockEngine::uses_tip_transfer()=false，不管传什么 tip 都不会生成 SOL 转账指令。
    #[cfg(feature = "harmonic")]
    if let Some(c) = &d.harmonic {
        let cu_limit = cu.0.unwrap_or(200_000) as u64;
        let tip_lamports = tip_strategy
            .map(|s| s.compute(0)) // Harmonic min=0；Absolute(n)→n，Ratio→0
            .unwrap_or(0);
        let tip_derived_cu_price = if cu_limit > 0 && tip_lamports > 0 {
            tip_lamports.saturating_mul(1_000_000) / cu_limit
        } else {
            0
        };
        // 取 MAX：tip 转换值 vs 调用方原始 cu_price
        // Harmonic revert protection 保证失败不付钱，取高的竞价更有力且无额外风险
        let harmonic_cu_price = tip_derived_cu_price.max(cu.1.unwrap_or(0));
        let harmonic_cu = (
            cu.0,
            if harmonic_cu_price > 0 {
                Some(harmonic_cu_price)
            } else {
                None
            },
        );
        // tip=None，uses_tip_transfer()=false 保证不生成 SOL 转账指令
        //
        // ⚠️ **重复发 [`HARMONIC_FIRE_TIMES`] 遍** —— 策略组经验：Harmonic 单次
        //    投递不稳定，重复投递同一个交易（nonce 固定 ⇒ 字节与签名都相同，
        //    链上只会成功一次、只付一次费）可显著提高上链率。
        for i in 0..HARMONIC_FIRE_TIMES {
            fire_client(
                c,
                ixs,
                &ctx.payer,
                None,
                &ctx.hash_param,
                &harmonic_cu,
                &ctx.alt,
                ctx.fired.as_ref(),
                ctx.trace.as_ref(),
                Some(&*MEMO_TAG),
                &mut sigs,
            );
            if i + 1 < HARMONIC_FIRE_TIMES {
                log::debug!("[harmonic_mode] 第 {}/{} 遍投递", i + 1, HARMONIC_FIRE_TIMES);
            }
        }
    }

    // AstralaneQuic / Temporal：tip_strategy × 0.9，不带 cu_price
    #[cfg(feature = "astralane_quic")]
    fire_no_price!(d.astralane_quic, tip: tip_09);
    // Node1 QUIC：与同平台 HTTP 通道口径一致，吃调用方 tip（不打 0.9 折扣）
    #[cfg(feature = "nodeone_quic")]
    fire_no_price!(d.nodeone_quic, tip: tip_strategy);

    // Temporal 在 **Harmonic 场景**吃指定 tip（×0.9），这是注入点保留的唯一路径
    #[cfg(feature = "temporal")]
    fire_no_price!(d.temporal, tip: tip_09);

    // 其他所有平台：tip_strategy，不带 cu_price
    #[cfg(feature = "everstake_quic")]
    fire_no_price!(d.everstake_quic, tip: tip_strategy);

    #[cfg(feature = "everstake")]
    fire_no_price!(d.everstake, tip: tip_strategy);

    #[cfg(feature = "flash_block")]
    fire_no_price!(d.flash_block, tip: tip_strategy);
    #[cfg(feature = "flash_block_quic")]
    fire_no_price!(d.flash_block_quic, tip: tip_strategy);

    #[cfg(feature = "astralane")]
    fire_no_price!(d.astralane, tip: tip_strategy);

    #[cfg(feature = "titan")]
    if gbx {
        fire_no_price!(d.titan, tip: tip_strategy);
    }
    #[cfg(not(feature = "titan"))]
    let _ = gbx;

    #[cfg(feature = "nodeone")]
    fire_no_price!(d.nodeone, tip: tip_strategy);

    #[cfg(feature = "blockrazor")]
    fire_no_price!(d.blockrazor, tip: tip_strategy);

    #[cfg(feature = "helius")]
    fire_no_price!(d.helius_max, tip: tip_strategy);

    #[cfg(feature = "helius")]
    fire_no_price!(d.helius_swqos, tip: tip_strategy);

    #[cfg(feature = "zeroslot")]
    fire_no_price!(d.zeroslot, tip: tip_strategy);

    #[cfg(feature = "nextblock")]
    fire_no_price!(d.nextblock, tip: tip_strategy);

    #[cfg(feature = "stellium")]
    fire_no_price!(d.stellium, tip: tip_strategy);

    #[cfg(feature = "landx")]
    fire_no_price!(d.landx, tip: tip_strategy);
    #[cfg(feature = "landx_udp")]
    fire_no_price!(d.landx_udp, tip: tip_strategy);

    #[cfg(feature = "jito")]
    fire_no_price!(d.jito, tip: tip_strategy);

    confirm_tx(rx, sigs, timeout_secs).await
}

// ── jito_mode ─────────────────────────────────────────────────────────────────

/// Jito 节点出块：只发带 tip 的版本，跳过所有纯 cu_price 的交易。
///
/// Jito 的出块优先级由 tip（SOL 转账）决定，cu_price 对排序几乎无帮助。
/// 所以只发 `fire_no_price!` 版本（有 tip 无 cu_price），
/// 原来仅 `fire_with_price!` 的平台直接跳过。
async fn jito_mode<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    // Jito 模式：只带 tip，不带 cu_price，cu_limit 从调用方透传
    let cu_no_price = (cu.0, None);

    macro_rules! fire_tip_only {
        // 默认：吃调用方指定的 `tip_strategy`
        ($client_opt:expr $(,)?) => {
            fire_tip_only!($client_opt, tip_strategy)
        };
        // 显式指定该平台的 tip 策略（`None` = 平台最低）
        ($client_opt:expr, $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // 只发带 tip 的版本：fire_both 平台取 no_price 那笔，fire_with_price 平台跳过
    #[cfg(feature = "astralane_quic")]
    fire_tip_only!(d.astralane_quic);
    #[cfg(feature = "nodeone_quic")]
    fire_tip_only!(d.nodeone_quic);
    #[cfg(feature = "astralane")]
    fire_tip_only!(d.astralane);

    #[cfg(feature = "titan")]
    if gbx {
        fire_tip_only!(d.titan);
    }
    #[cfg(not(feature = "titan"))]
    let _ = gbx;

    #[cfg(feature = "flash_block")]
    fire_tip_only!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_tip_only!(d.flash_block_quic);
    // Temporal：非 Harmonic 场景只给平台最低 tip（不吃调用方的 tip_strategy）
    #[cfg(feature = "temporal")]
    fire_tip_only!(d.temporal, TEMPORAL_TIP_NON_HARMONIC);
    #[cfg(feature = "zeroslot")]
    fire_tip_only!(d.zeroslot);
    #[cfg(feature = "jito")]
    fire_tip_only!(d.jito);

    // everstake_quic / everstake / nodeone / blockrazor / helius / nextblock / stellium
    // 这些平台在 fallback 里只发 cu_price 版本，Jito 模式下跳过

    confirm_tx(rx, sigs, timeout_secs).await
}

// ── fallback_mode ─────────────────────────────────────────────────────────────

async fn fallback_mode<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    timeout_secs: u64,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 该 leader 是否接入 GBX：在 Fallback 全平台广播上追加 Titan 通道
    gbx: bool,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let cu_no_price = (cu.0, None);

    // ── 三个宏 ──────────────────────────────────────────────────────────────
    //
    // 参数说明（所有 tip 均为 Option<TipStrategy>）：
    //   None          → fire_client 内部走平台 get_min_tip_amount()（平台默认）
    //   Some(Ratio(r))  → platform_min × r
    //   Some(Absolute(n)) → 精确 n lamports
    //
    // fire_both!(client, tip_with_price, tip_no_price)
    //   发两笔：带 cu_price 的用 tip_with_price，不带 cu_price 的用 tip_no_price。
    //   tip_with_price 通常取一个较小的值（避免被平台以 tip 不足为由丢弃，但不浪费费用）。
    //
    // fire_with_price!(client, tip)
    //   只发带 cu_price 的那笔。
    //
    // fire_no_price!(client, tip)
    //   只发不带 cu_price 的那笔。

    macro_rules! fire_with_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    macro_rules! fire_both {
        ($client_opt:expr, with_price: $tip1:expr, no_price: $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    t1,
                    &ctx.hash_param,
                    &cu,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    t2,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    macro_rules! fire_no_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // ── 各平台按特性组合 ────────────────────────────────────────────────────
    // 以下为示例配置，按实际平台特性调整：
    //
    //   fire_both!   → 适合既接受 cu_price 又接受 tip 的平台（大多数）
    //   fire_with_price! → 只想走 cu_price 竞价的平台
    //   fire_no_price!  → 主要靠 tip 排序的平台（如 Jito bundle）
    //
    // tip_with_price 推荐用略高于 1.0 的值（例如 Ratio(1.05) = 平台 min × 1.05），
    // 保证平台接受的同时不浪费太多费用。
    // tip_no_price 用 tip_strategy（调用方指定的完整 tip）。

    #[cfg(feature = "everstake_quic")]
    fire_with_price!(d.everstake_quic, tip: Some(TipStrategy::Ratio(1.05)));

    // everstake 与 everstake_quic 相互独立：各自 feature 打开就发，不做互斥
    #[cfg(feature = "everstake")]
    fire_with_price!(d.everstake, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "astralane_quic")]
    fire_both!(d.astralane_quic,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );
    #[cfg(feature = "nodeone_quic")]
    fire_both!(d.nodeone_quic,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );

    // astralane 与 astralane_quic 相互独立：各自 feature 打开就发，不做互斥
    #[cfg(feature = "astralane")]
    fire_both!(d.astralane,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );

    #[cfg(feature = "titan")]
    if gbx {
        fire_both!(d.titan,
            with_price: Some(TipStrategy::Ratio(1.05)),
            no_price:   tip_strategy,
        );
    }
    #[cfg(not(feature = "titan"))]
    let _ = gbx;

    #[cfg(feature = "flash_block")]
    fire_both!(d.flash_block,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );
    #[cfg(feature = "flash_block_quic")]
    fire_both!(d.flash_block_quic,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );

    #[cfg(feature = "nodeone")]
    fire_with_price!(d.nodeone, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "blockrazor")]
    fire_with_price!(d.blockrazor, tip: Some(TipStrategy::Ratio(1.05)));

    // Temporal：非 Harmonic 场景只给平台最低 tip（带 price / 纯 tip 两笔都不吃指定 tip）
    #[cfg(feature = "temporal")]
    fire_both!(d.temporal,
        with_price: TEMPORAL_TIP_NON_HARMONIC,
        no_price:   TEMPORAL_TIP_NON_HARMONIC,
    );

    #[cfg(feature = "helius")]
    fire_with_price!(d.helius_max, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "helius")]
    fire_with_price!(d.helius_swqos, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "zeroslot")]
    fire_both!(d.zeroslot,
        with_price: Some(TipStrategy::Ratio(1.05)),
        no_price:   tip_strategy,
    );

    #[cfg(feature = "nextblock")]
    fire_with_price!(d.nextblock, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "stellium")]
    fire_with_price!(d.stellium, tip: Some(TipStrategy::Ratio(1.05)));

    #[cfg(feature = "landx")]
    fire_with_price!(d.landx, tip: Some(TipStrategy::Ratio(1.05)));
    #[cfg(feature = "landx_udp")]
    fire_with_price!(d.landx_udp, tip: Some(TipStrategy::Ratio(1.05)));

    // Jito bundle 靠 tip 排序，cu_price 意义不大 → 只发 no_price 版本
    #[cfg(feature = "jito")]
    fire_no_price!(d.jito, tip: tip_strategy);

    // ── P2P.org Turbo：追加 P2P 自家 Syncro 通道（带 key 的私有端点）─────────
    // Syncro 同时接受 tip 与 cu_price，故与 flash_block/temporal 同款走 fire_both。
    #[cfg(feature = "syncro")]
    if add_syncro {
        fire_both!(d.syncro,
            with_price: Some(TipStrategy::Ratio(1.05)),
            no_price:   tip_strategy,
        );
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;

    confirm_tx(rx, sigs, timeout_secs).await
}

// ── fallback_cost_mode ────────────────────────────────────────────────────────

/// cost 语义下的 fallback（对应 `CostConfig` 单预算）。
///
/// 与 [`fallback_mode`] 结构一致，但显式区分 cost 语义需要的**两个 tip 值**，
/// 避免「带 cu_price 那笔」和「纯 tip 那笔」被一刀切塞同一个 tip：
/// - **带 price 那笔**（`fire_with_price` / `fire_both` 的 with_price 笔）：
///   tip = `Ratio(config.tip_rate)`（低比例保底，替代 fallback 写死的 1.05），
///   cu_price = `cost_amount × 1e6 / cu_limit`（cost 全额换算到 gas）。
/// - **纯 tip 那笔**（`fire_both` 的 no_price 笔 / jito）：tip = `Absolute(cost_amount)` 全额。
///
/// single nonce → 全平台只有一笔上链、只付一次费，故两笔各自尽力花到 `cost_amount`。
async fn fallback_cost_mode<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    config: CostConfig,
    timeout_secs: u64,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 该 leader 是否接入 GBX：在 Fallback 全平台广播上追加 Titan 通道
    gbx: bool,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let CostConfig {
        cost_amount,
        cu_limit,
        tip_rate,
    } = config;

    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    // 带 price 那笔的 cu_price：cost 全额经 cu_limit 换算（micro-lamports/CU）。
    let cu_price = if cu_limit > 0 {
        cost_amount.saturating_mul(1_000_000) / cu_limit as u64
    } else {
        0
    };
    let cu = (Some(cu_limit), if cu_price > 0 { Some(cu_price) } else { None });
    let cu_no_price = (Some(cu_limit), None);

    // 两个 tip 值：带 price 那笔用低比例保底，纯 tip 那笔用全额。
    let with_price_tip = Some(TipStrategy::Ratio(tip_rate));
    let no_price_tip = Some(TipStrategy::Absolute(cost_amount));

    macro_rules! fire_with_price {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(with_price_tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    macro_rules! fire_both {
        // 默认：带 price 笔用 `with_price_tip`、纯 tip 笔用 `no_price_tip`
        ($client_opt:expr $(,)?) => {
            fire_both!($client_opt, with_price_tip, no_price_tip)
        };
        // 显式指定两笔的 tip 策略（Temporal 非 Harmonic 场景传两个 `None`）
        ($client_opt:expr, $tip1:expr, $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    t1,
                    &ctx.hash_param,
                    &cu,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    t2,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    macro_rules! fire_no_price {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(no_price_tip, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // ── 平台组合（与 fallback_mode 一致，只是 tip 值换成 cost 语义） ─────
    #[cfg(feature = "everstake_quic")]
    fire_with_price!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    fire_with_price!(d.everstake);

    #[cfg(feature = "astralane_quic")]
    fire_both!(d.astralane_quic);
    #[cfg(feature = "nodeone_quic")]
    fire_both!(d.nodeone_quic);
    #[cfg(feature = "astralane")]
    fire_both!(d.astralane);

    #[cfg(feature = "titan")]
    if gbx {
        fire_both!(d.titan);
    }
    #[cfg(not(feature = "titan"))]
    let _ = gbx;

    #[cfg(feature = "flash_block")]
    fire_both!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_both!(d.flash_block_quic);

    #[cfg(feature = "nodeone")]
    fire_with_price!(d.nodeone);
    #[cfg(feature = "blockrazor")]
    fire_with_price!(d.blockrazor);

    // Temporal：非 Harmonic 场景只给平台最低 tip（两笔都不吃 cost 语义的 tip 值）
    #[cfg(feature = "temporal")]
    fire_both!(d.temporal, TEMPORAL_TIP_NON_HARMONIC, TEMPORAL_TIP_NON_HARMONIC);

    #[cfg(feature = "helius")]
    fire_with_price!(d.helius_max);

    #[cfg(feature = "helius")]
    fire_with_price!(d.helius_swqos);

    #[cfg(feature = "zeroslot")]
    fire_both!(d.zeroslot);

    #[cfg(feature = "nextblock")]
    fire_with_price!(d.nextblock);
    #[cfg(feature = "stellium")]
    fire_with_price!(d.stellium);
    #[cfg(feature = "landx")]
    fire_with_price!(d.landx);
    #[cfg(feature = "landx_udp")]
    fire_with_price!(d.landx_udp);

    // Jito bundle 靠 tip 排序 → 只发 no_price（全额 tip）
    #[cfg(feature = "jito")]
    fire_no_price!(d.jito);

    // ── P2P.org Turbo：追加 P2P 自家 Syncro 通道（带 key 的私有端点）─────────
    // cost 语义下与 astralane/flash_block/temporal 同款双发：带 price 笔用
    // Ratio(tip_rate) 保底、纯 tip 笔拿全额 cost。
    #[cfg(feature = "syncro")]
    if add_syncro {
        fire_both!(d.syncro);
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;

    confirm_tx(rx, sigs, timeout_secs).await
}

// ── dispatch_cheap ─────────────────────────────────────────────────────────────

/// 低成本发送：不走 oracle 路由，只发少数几家平台单轮，省费用。
///
/// 选取原则：接受 tip 且延迟低的平台，不做双轮竞价。
/// 对应原 `send_utils::send_cheap` 的平台选择逻辑。
pub(crate) async fn dispatch_cheap<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    macro_rules! fire_cheap {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(tip_strategy, min);
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // QUIC / HTTP 各自独立：对应 feature 打开就发（两者都开则双通道）
    #[cfg(feature = "everstake_quic")]
    fire_cheap!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    fire_cheap!(d.everstake);

    // Astralane：QUIC 与普通版各自独立，对应 feature 打开就发
    #[cfg(feature = "astralane_quic")]
    fire_cheap!(d.astralane_quic);
    #[cfg(feature = "nodeone_quic")]
    fire_cheap!(d.nodeone_quic);
    #[cfg(feature = "astralane")]
    fire_cheap!(d.astralane);

    // 少数 HTTP 平台
    #[cfg(feature = "flash_block")]
    fire_cheap!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_cheap!(d.flash_block_quic);
    // Jito（靠 tip 排序，便宜但有效）
    #[cfg(feature = "jito")]
    fire_cheap!(d.jito);

    confirm_tx(rx, sigs, timeout_secs).await.map_err(anyhow::Error::new)
}

// ── tip_only_auto ────────────────────────────────────────────────────────

/// Tip-only 自动模式：cu_price 由 cu_limit 反推，总价不超过 0.0001 SOL。
async fn tip_only_auto<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    cu: (Option<u32>, Option<u64>),
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    // cu_price：以 max_price（总 priority fee ≤ 0.0001 SOL 反推）作为上限，
    // 调用方显式传入的小值原样保留（不强制抬到上限），只有超过上限才被 clamp；
    // 无输入时用 80% 上限兜底（保持原有默认行为）。
    let cu_limit = cu.0.unwrap_or(200_000);
    let max_price = 100_000u64.saturating_mul(1_000_000) / cu_limit as u64;
    let cu_price = match cu.1 {
        Some(p) => p.min(max_price),
        None => (max_price as f64 * 0.8) as u64,
    };

    // 用 tip_strategy 或 5000 lamports 作为最低 tip
    let min_tip_floor = tip_strategy.map(|s| s.compute(0)).unwrap_or(5_000);

    // Helius Max 先发（高优先级单发）
    #[cfg(feature = "helius")]
    if let Some(c) = &d.helius_max {
        let tip = Some(min_tip_floor.max(c.as_ref().get_min_tip_amount()));
        fire_client(
            c,
            ixs,
            &ctx.payer,
            tip,
            &ctx.hash_param,
            &(Some(cu_limit), Some(cu_price)),
            &ctx.alt,
            ctx.fired.as_ref(),
            ctx.trace.as_ref(),
            Some(&*MEMO_TAG),
            &mut sigs,
        );
    }

    fire_all_parallel(
        d,
        ixs,
        ctx,
        min_tip_floor,
        cu_limit,
        Some(cu_price),
        Some(MEMO_TAG.to_string()),
        false, // harmonic_scene = false（TipOnly 路由）
        false,
        gbx,
        &mut sigs,
    )
    .await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ── dispatch_tip_only ────────────────────────────────────────────────────────

/// 纯 tip 竞价：不参与 cu_price 竞争，全平台一发，tip 至少 `min_tip_floor`。
pub(crate) async fn dispatch_tip_only<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    route: SendRoute,
    min_tip_floor: u64,
    cu_limit: u32,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let result = match route {
        SendRoute::Harmonic => tip_only_harmonic(d, ixs, ctx, min_tip_floor, cu_limit, gbx, timeout_secs).await,
        SendRoute::Jito => tip_only_jito(d, ixs, ctx, min_tip_floor, cu_limit, gbx, timeout_secs).await,
        // P2pTurbo = 全平台 tip-only + 追加 Syncro 通道
        SendRoute::P2pTurbo => tip_only_fallback(d, ixs, ctx, min_tip_floor, cu_limit, timeout_secs, true, gbx).await,
        SendRoute::Fallback => tip_only_fallback(d, ixs, ctx, min_tip_floor, cu_limit, timeout_secs, false, gbx).await,
        SendRoute::TipOnly => tip_only_fallback(d, ixs, ctx, min_tip_floor, cu_limit, timeout_secs, false, gbx).await,
    };
    result.map_err(|e| anyhow::Error::from(e).context("send_tip_only failed"))
}

/// 并行版 fire_all_tip_platforms：所有平台并发 build+sign+send。
/// 总延迟 = max(单个平台 build 时间) 而非 sum。
async fn fire_all_parallel(
    d: &TxDispacher<impl SlotOracle>,
    ixs: &[Instruction],
    ctx: &SendContext,
    min_tip_floor: u64,
    cu_limit: u32,
    cu_price: Option<u64>,
    memo: Option<String>,
    // 是否 Harmonic 出块场景（route = Harmonic）：只有它为 `true` 时 Temporal 才吃
    // `min_tip_floor`，否则 Temporal 只给平台最低 tip。
    harmonic_scene: bool,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 是否追加 Titan (GBX) 通道（GBX leader 且走 Fallback/TipOnly 时为 true）
    add_titan: bool,
    sigs: &mut HashSet<Signature>,
) {
    use sol_tx_send::platform_clients::{BuildTx, BuildV0Tx, SendTx};
    use std::sync::Mutex;

    let sigs_shared = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    let cu = (Some(cu_limit), cu_price);

    macro_rules! spawn_fire {
        // 默认：tip = max(min_tip_floor, 平台最低)
        ($client_opt:expr $(,)?) => {
            spawn_fire!($client_opt, false)
        };
        // `$min_only = true`：只给平台最低 tip（Temporal 非 Harmonic 场景用）
        ($client_opt:expr, $min_only:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let c = Arc::clone(c);
                let ixs = ixs.to_vec();
                let payer = ctx.payer.clone();
                let tip = Some(if $min_only {
                    c.get_min_tip_amount()
                } else {
                    min_tip_floor.max(c.get_min_tip_amount())
                });
                let hash_param = ctx.hash_param.clone();
                let cu = cu;
                let alt = ctx.alt.clone();
                let memo = memo.clone();
                let sigs = sigs_shared.clone();
                let fired = ctx.fired.clone();
                let region = crate::region_pool::current_region();
                let slot = crate::region_pool::current_slot();
                let gas_lamports = crate::fire::v0_gas_lamports(cu);
                // build 在 spawn 出来的 task 里做，task-local 不会继承 —— 必须显式带过去，
                // 否则会「用 alt key 算 tip / 用默认 key 建交易并发送」，而且无声无息。
                let key_profile = crate::channel_pool::current_key_profile();
                handles.push(tokio::spawn(crate::channel_pool::with_send_scope(
                    region,
                    key_profile.clone(),
                    async move {
                        let memo_ref: Option<&str> = memo.as_deref();
                        let memo_vec: Option<Vec<&str>> = memo_ref.map(|m| vec![m]);
                        match c.build_v0_tx(&ixs, &payer, &tip, &hash_param, &cu, &alt, memo_vec) {
                            Ok(env) => {
                                let sig = env.sig();
                                let tx = env.inner_tx().clone();
                                log::info!(
                                    "[par] 🚀 {} slot={:?} region_hint={:?} tip={:?} cu={:?} gas_lamports={:?} sig={}",
                                    c,
                                    slot,
                                    region,
                                    tip,
                                    cu,
                                    gas_lamports,
                                    sig
                                );
                                sigs.lock().unwrap().push(sig);
                                if let Some(hook) = &fired {
                                    hook(sig);
                                }
                                let sender = Arc::clone(&c);
                                let key_profile_for_send = key_profile.clone();
                                tokio::spawn(async move {
                                    // 与 fire_client 一致：task-local 不跨 spawn，发送前重新 scope。
                                    let res =
                                        crate::channel_pool::with_send_scope(region, key_profile_for_send, sender.send_tx(&tx))
                                            .await;
                                    if let Err(e) = res {
                                        log::error!(
                                            "[par] {} send failed: {} (slot={:?} region_hint={:?} tip={:?} sig={})",
                                            sender,
                                            e,
                                            slot,
                                            region,
                                            tip,
                                            sig
                                        );
                                    }
                                });
                            }
                            Err(e) => {
                                log::error!(
                                    "[par] {} build: {} (slot={:?} region_hint={:?} tip={:?} cu={:?})",
                                    c,
                                    e,
                                    slot,
                                    region,
                                    tip,
                                    cu
                                );
                            }
                        }
                    },
                )));
            }
        };
    }

    #[cfg(feature = "everstake_quic")]
    spawn_fire!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    spawn_fire!(d.everstake);
    #[cfg(feature = "astralane_quic")]
    spawn_fire!(d.astralane_quic);
    #[cfg(feature = "nodeone_quic")]
    spawn_fire!(d.nodeone_quic);
    #[cfg(feature = "astralane")]
    spawn_fire!(d.astralane);
    #[cfg(feature = "flash_block")]
    spawn_fire!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    spawn_fire!(d.flash_block_quic);
    // Temporal：只在 Harmonic 场景吃指定的 min_tip_floor，其余场景只给平台最低 tip
    #[cfg(feature = "temporal")]
    spawn_fire!(d.temporal, !harmonic_scene);
    #[cfg(feature = "zeroslot")]
    spawn_fire!(d.zeroslot);
    #[cfg(feature = "nodeone")]
    spawn_fire!(d.nodeone);
    #[cfg(feature = "blockrazor")]
    spawn_fire!(d.blockrazor);
    #[cfg(feature = "helius")]
    spawn_fire!(d.helius_max);
    #[cfg(feature = "helius")]
    spawn_fire!(d.helius_swqos);
    #[cfg(feature = "nextblock")]
    spawn_fire!(d.nextblock);
    #[cfg(feature = "stellium")]
    spawn_fire!(d.stellium);
    #[cfg(feature = "landx")]
    spawn_fire!(d.landx);
    #[cfg(feature = "landx_udp")]
    spawn_fire!(d.landx_udp);

    // P2P.org Turbo：追加 Syncro 通道（tip-only：tip=max(floor, 平台最低)，带 cu_price）
    #[cfg(feature = "syncro")]
    if add_syncro {
        spawn_fire!(d.syncro);
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;
    #[cfg(feature = "titan")]
    if add_titan {
        spawn_fire!(d.titan);
    }
    #[cfg(not(feature = "titan"))]
    let _ = add_titan;
    #[cfg(not(feature = "temporal"))]
    let _ = harmonic_scene;

    for h in handles {
        let _ = h.await;
    }
    for sig in sigs_shared.lock().unwrap().iter() {
        sigs.insert(*sig);
    }
}

/// Harmonic 出块：发 Harmonic + 全平台 tip-only（不加 cu_price）。
/// Harmonic 的 tip 会被内部转为 cu_price 竞价。
async fn tip_only_harmonic<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    min_tip_floor: u64,
    cu_limit: u32,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    // Harmonic: tip → cu_price 转换（Harmonic 竞价 = priority fee）
    #[cfg(feature = "harmonic")]
    if let Some(c) = &d.harmonic {
        let cu = cu_limit as u64;
        let cu_price = if cu > 0 {
            min_tip_floor.saturating_mul(1_000_000) / cu
        } else {
            0
        };
        let harmonic_cu = (Some(cu_limit), if cu_price > 0 { Some(cu_price) } else { None });
        // ⚠️ 重复发 [`HARMONIC_FIRE_TIMES`] 遍（同 `harmonic_mode` 的理由）
        for i in 0..HARMONIC_FIRE_TIMES {
            fire_client(
                c,
                ixs,
                &ctx.payer,
                None,
                &ctx.hash_param,
                &harmonic_cu,
                &ctx.alt,
                ctx.fired.as_ref(),
                ctx.trace.as_ref(),
                Some(&*MEMO_TAG),
                &mut sigs,
            );
            if i + 1 < HARMONIC_FIRE_TIMES {
                log::debug!("[tip_only_harmonic] 第 {}/{} 遍投递", i + 1, HARMONIC_FIRE_TIMES);
            }
        }
    }

    fire_all_parallel(
        d,
        ixs,
        ctx,
        min_tip_floor,
        cu_limit,
        None,
        Some(MEMO_TAG.to_string()),
        true, // harmonic_scene = true（Harmonic 路由，Temporal 吃指定 tip）
        false,
        gbx,
        &mut sigs,
    )
    .await;
    confirm_tx(rx, sigs, timeout_secs).await.map_err(anyhow::Error::new)
}

/// Jito 出块：只发 tip-capable 平台（Jito/QUIC/FlashBlock 等）。
async fn tip_only_jito<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    min_tip_floor: u64,
    cu_limit: u32,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let cu_no_price = (Some(cu_limit), None);

    macro_rules! fire_tip {
        // 默认：tip = max(min_tip_floor, 平台最低)
        ($client_opt:expr $(,)?) => {
            fire_tip!($client_opt, min_tip_floor)
        };
        // 显式指定该平台的 tip 下限（`0` = 平台最低）
        ($client_opt:expr, $floor:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = Some($floor.max(min));
                fire_client(
                    c,
                    ixs,
                    &ctx.payer,
                    tip,
                    &ctx.hash_param,
                    &cu_no_price,
                    &ctx.alt,
                    ctx.fired.as_ref(),
                    ctx.trace.as_ref(),
                    Some(&*MEMO_TAG),
                    &mut sigs,
                );
            }
        };
    }

    // Jito 模式：只发 tip-capable 平台
    #[cfg(feature = "astralane_quic")]
    fire_tip!(d.astralane_quic);
    #[cfg(feature = "nodeone_quic")]
    fire_tip!(d.nodeone_quic);
    #[cfg(feature = "astralane")]
    fire_tip!(d.astralane);

    #[cfg(feature = "titan")]
    if gbx {
        fire_tip!(d.titan);
    }
    #[cfg(not(feature = "titan"))]
    let _ = gbx;
    #[cfg(feature = "flash_block")]
    fire_tip!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_tip!(d.flash_block_quic);
    // Temporal：非 Harmonic 场景只给平台最低 tip
    #[cfg(feature = "temporal")]
    fire_tip!(d.temporal, TEMPORAL_TIP_FLOOR_NON_HARMONIC);
    #[cfg(feature = "zeroslot")]
    fire_tip!(d.zeroslot);
    #[cfg(feature = "jito")]
    fire_tip!(d.jito);

    confirm_tx(rx, sigs, timeout_secs).await.map_err(anyhow::Error::new)
}

/// Fallback：全平台 tip-only 一发。
async fn tip_only_fallback<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    min_tip_floor: u64,
    cu_limit: u32,
    timeout_secs: u64,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 是否追加 Titan (GBX) 通道
    gbx: bool,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    fire_all_parallel(
        d,
        ixs,
        ctx,
        min_tip_floor,
        cu_limit,
        None,
        Some(MEMO_TAG.to_string()),
        false, // harmonic_scene = false（Fallback / P2pTurbo 路由）
        add_syncro,
        gbx,
        &mut sigs,
    )
    .await;
    confirm_tx(rx, sigs, timeout_secs).await.map_err(anyhow::Error::new)
}

// ══════════════════════════════════════════════════════════════════════════════
// V1 版本
//
// 与 V0 的唯一差异是**构建参数**：
//    V0: `cu: (Option<u32>, Option<u64>)` + `alt: &Arc<Vec<AddressLookupTableAccount>>`
//    V1: `config: V1TxConfig`（CU 上限 + priority_fee + loaded_accounts_data_size + heap）
//
// V1 不支持地址查找表，账户全部内联，故没有 alt 参数。
//
// **priority_fee 的语义与 V0 的 cu_price 不同**：
//   V0 `cu_price` 是单价（micro-lamports/CU），总费 = cu_price × cu_limit / 1e6；
//   V1 `priority_fee` 是**总额**（lamports）。故 V0 里所有 `x × 1_000_000 / cu_limit`
//   的换算在 V1 下**全部去掉**，直接把 lamports 总额塞进 `priority_fee`。
//
// 各模式的平台组合与行为与 V0 完全一致，只换构建参数。
// ══════════════════════════════════════════════════════════════════════════════

/// V1 版 [`dispatch`]。`route` / `tip_strategy` 语义与 V0 一致。
///
/// ⚠️ **FIFO 语义与 V0 不同**：V0 命中 FIFO 时 `tip=None`（不参与竞价），
/// V1 改为「**tip 原样给、gas 不给**」（见 [`TxDispacher::send_v1`]）。
pub(crate) async fn dispatch_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    route: SendRoute,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    // 保底 gas（`SpendMode::FixedTip.gas`）—— **只在 Fallback 的 tip 竞价腿落地**，
    // 其余 mode 一律忽略（见 `SpendMode::FixedTip` 的文档）。
    tip_leg_gas: Option<u64>,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let result = match route {
        SendRoute::Harmonic => harmonic_mode_v1(d, ixs, ctx, tip_strategy, config, memo, gbx, timeout_secs).await,
        SendRoute::Jito => jito_mode_v1(d, ixs, ctx, tip_strategy, config, memo, gbx, timeout_secs).await,
        SendRoute::Fallback => {
            fallback_mode_v1(d, ixs, ctx, tip_strategy, config, tip_leg_gas, memo, timeout_secs, false, gbx).await
        }
        // P2pTurbo = Fallback 全平台广播 + 追加 Syncro 通道
        SendRoute::P2pTurbo => {
            fallback_mode_v1(d, ixs, ctx, tip_strategy, config, tip_leg_gas, memo, timeout_secs, true, gbx).await
        }
        SendRoute::TipOnly => tip_only_auto_v1(d, ixs, ctx, tip_strategy, config, memo, gbx, timeout_secs).await,
    };
    result.map_err(|e| anyhow::Error::from(e).context("send_v1 failed"))
}

// ── dispatch_with_cost_v1 ─────────────────────────────────────────────────────

/// V1 版 [`dispatch_with_cost`] —— **单预算 `cost`，由各 mode 决定落地通道**。
///
/// 与 [`dispatch_v1`] 的分工：
///
/// - `dispatch_v1`：调用方**已经决定**了落地形式（`tip_strategy` + `config.priority_fee`）
/// - 本函数：调用方只给**意图**（`CostTxConfig.cost`），**落地由各 mode 按平台性质决定**
///
/// # 为什么不能只转接给 `dispatch_v1`
///
/// `dispatch_v1` 只接受**一个** `V1TxConfig`，而 cost 语义在 Fallback 下需要
/// **两套 config**（带 price 笔 `priority_fee=cost`、纯 tip 笔 `priority_fee=None`）
/// **加两个 tip 值**（带 price 笔 `Ratio(tip_rate)`、纯 tip 笔 `Absolute(cost)`）。
/// 这是 V0 `dispatch_with_cost` 早就解决的问题，V1 照搬同样的结构。
///
/// 与 V0 的差异：V0 用 `cu_price = cost × 1e6 / cu_limit`，V1 直接
/// `priority_fee = cost`（两者数学等价：`priority_fee = cu_price × cu_limit / 1e6`）。
pub(crate) async fn dispatch_with_cost_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    route: SendRoute,
    config: CostTxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let result = match route {
        SendRoute::Harmonic => harmonic_cost_mode_v1(d, ixs, ctx, config, memo, gbx, timeout_secs).await,
        SendRoute::Jito => jito_cost_mode_v1(d, ixs, ctx, config, memo, gbx, timeout_secs).await,
        SendRoute::TipOnly => tip_only_cost_mode_v1(d, ixs, ctx, config, memo, gbx, timeout_secs).await,
        // Fallback 是**兜底**：路由没命中具体出块源时走这条，需要双发（with_price + 纯 tip）。
        SendRoute::Fallback => fallback_cost_mode_v1(d, ixs, ctx, config, memo, timeout_secs, false, gbx).await,
        // P2pTurbo = Fallback cost 双发 + 追加 Syncro 通道
        SendRoute::P2pTurbo => fallback_cost_mode_v1(d, ixs, ctx, config, memo, timeout_secs, true, gbx).await,
    };
    result.map_err(|e| anyhow::Error::from(e).context("send_with_cost_v1 failed"))
}

// ── harmonic_mode_v1 ──────────────────────────────────────────────────────────

/// V1 版 [`harmonic_mode`]。
///
/// Harmonic 自己：tip 折算成 `priority_fee`（**V1 下无需除 cu_limit**，priority_fee 本就是总额）。
/// 其他平台：只有 SOL tip，`priority_fee = None`。
async fn harmonic_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let ixs = Arc::new(ixs.to_vec());
    let mut handles = Vec::new();
    let V1TxConfig {
        compute_unit_limit,
        loaded_accounts_data_size_limit,
        heap_size,
        ..
    } = config;
    // no_price 那笔：保留 cu 上限相关参数，priority_fee = None
    let cfg_no_price = V1TxConfig {
        priority_fee: None,
        compute_unit_limit,
        loaded_accounts_data_size_limit,
        heap_size,
    };

    // AstralaneQuic / Temporal 用 tip_strategy × 0.9
    let tip_09 = tip_strategy.map(|s| s.scaled(0.9));

    macro_rules! fire_v1_no_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_no_price_inline {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
            }
        };
    }

    if gbx {
        // GBX leader：Astralane -> Titan -> NodeOneQuic 串行优先，其余继续并行。
        #[cfg(feature = "astralane")]
        fire_v1_no_price_inline!(d.astralane, tip: tip_strategy);
        tokio::task::yield_now().await;
        #[cfg(feature = "titan")]
        fire_v1_no_price_inline!(d.titan, tip: tip_strategy);
        tokio::task::yield_now().await;
        #[cfg(feature = "nodeone_quic")]
        fire_v1_no_price_inline!(d.nodeone_quic, tip: tip_strategy);
        tokio::task::yield_now().await;
    } else {
        // 优先平台：NodeOneQuic + Astralane HTTP 先同步 build 并立即 spawn send。
        #[cfg(feature = "nodeone_quic")]
        fire_v1_no_price_inline!(d.nodeone_quic, tip: tip_strategy);
        // 先让 NodeOneQuic 的 send 拿到一次调度，再 build Astralane。
        tokio::task::yield_now().await;
        #[cfg(feature = "astralane")]
        fire_v1_no_price_inline!(d.astralane, tip: tip_strategy);
        tokio::task::yield_now().await;
    }

    // Harmonic：tip_strategy → priority_fee（**总额，不除 cu_limit**）
    //
    // ⚠️ **重复发 [`HARMONIC_FIRE_TIMES`] 遍** —— 策略组经验：Harmonic 单次投递
    //    不稳定，重复投递同一个交易（nonce 固定 ⇒ 字节与签名都相同，链上只会
    //    成功一次、只付一次费）可显著提高上链率。
    #[cfg(feature = "harmonic")]
    if let Some(c) = &d.harmonic {
        let tip_lamports = tip_strategy.map(|s| s.compute(0)).unwrap_or(0);
        // 取 MAX：tip 转换值 vs 调用方原始 priority_fee
        let priority_fee = tip_lamports.max(config.priority_fee.unwrap_or(0));
        let harmonic_cfg = V1TxConfig {
            priority_fee: if priority_fee > 0 { Some(priority_fee) } else { None },
            compute_unit_limit,
            loaded_accounts_data_size_limit,
            heap_size,
        };
        // tip=None，uses_tip_transfer()=false 保证不生成 SOL 转账指令。
        // 三遍投递用的是同一笔已签名交易（nonce 固定、无 tip、无随机地址），
        // 所以只 build/sign 一次，再并发 send 3 次。
        handles.push(spawn_fire_v1_client(
            Arc::clone(c),
            Arc::clone(&ixs),
            ctx.clone(),
            None,
            harmonic_cfg,
            Some(memo.unwrap_or(&*MEMO_TAG)),
            HARMONIC_FIRE_TIMES,
        ));
    }

    #[cfg(feature = "astralane_quic")]
    fire_v1_no_price!(d.astralane_quic, tip: tip_09);
    // Temporal 在 **Harmonic 场景**吃指定 tip（×0.9），这是注入点保留的唯一路径
    #[cfg(feature = "temporal")]
    fire_v1_no_price!(d.temporal, tip: tip_09);

    #[cfg(feature = "everstake_quic")]
    fire_v1_no_price!(d.everstake_quic, tip: tip_strategy);
    #[cfg(feature = "everstake")]
    fire_v1_no_price!(d.everstake, tip: tip_strategy);
    #[cfg(feature = "flash_block")]
    fire_v1_no_price!(d.flash_block, tip: tip_strategy);
    #[cfg(feature = "flash_block_quic")]
    fire_v1_no_price!(d.flash_block_quic, tip: tip_strategy);
    #[cfg(feature = "nodeone")]
    fire_v1_no_price!(d.nodeone, tip: tip_strategy);
    #[cfg(feature = "blockrazor")]
    fire_v1_no_price!(d.blockrazor, tip: tip_strategy);
    #[cfg(feature = "helius")]
    fire_v1_no_price!(d.helius_max, tip: tip_strategy);
    #[cfg(feature = "helius")]
    fire_v1_no_price!(d.helius_swqos, tip: tip_strategy);
    #[cfg(feature = "zeroslot")]
    fire_v1_no_price!(d.zeroslot, tip: tip_strategy);
    #[cfg(feature = "nextblock")]
    fire_v1_no_price!(d.nextblock, tip: tip_strategy);
    #[cfg(feature = "stellium")]
    fire_v1_no_price!(d.stellium, tip: tip_strategy);
    #[cfg(feature = "landx")]
    fire_v1_no_price!(d.landx, tip: tip_strategy);
    #[cfg(feature = "landx_udp")]
    fire_v1_no_price!(d.landx_udp, tip: tip_strategy);
    #[cfg(feature = "jito")]
    fire_v1_no_price!(d.jito, tip: tip_strategy);

    join_v1_builds(handles, &mut sigs).await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ── jito_mode_v1 ──────────────────────────────────────────────────────────────

/// V1 版 [`jito_mode`]：只发带 tip 的版本，`priority_fee = None`。
async fn jito_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let ixs = Arc::new(ixs.to_vec());
    let mut handles = Vec::new();
    let cfg_no_price = V1TxConfig {
        priority_fee: None,
        ..config
    };

    macro_rules! fire_v1_tip_only {
        // 默认：吃调用方指定的 `tip_strategy`
        ($client_opt:expr $(,)?) => {
            fire_v1_tip_only!($client_opt, tip_strategy)
        };
        // 显式指定该平台的 tip 策略（`None` = 平台最低）
        ($client_opt:expr, $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_tip_only_inline {
        ($client_opt:expr $(,)?) => {
            fire_v1_tip_only_inline!($client_opt, tip_strategy)
        };
        ($client_opt:expr, $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
            }
        };
    }

    if gbx {
        // GBX leader：Astralane -> Titan -> NodeOneQuic 串行优先，其余继续并行。
        #[cfg(feature = "astralane")]
        fire_v1_tip_only_inline!(d.astralane);
        tokio::task::yield_now().await;
        #[cfg(feature = "titan")]
        fire_v1_tip_only_inline!(d.titan);
        tokio::task::yield_now().await;
        #[cfg(feature = "nodeone_quic")]
        fire_v1_tip_only_inline!(d.nodeone_quic);
        tokio::task::yield_now().await;
    } else {
        // 优先平台：NodeOneQuic + Astralane HTTP 先同步 build 并立即 spawn send。
        #[cfg(feature = "nodeone_quic")]
        fire_v1_tip_only_inline!(d.nodeone_quic);
        tokio::task::yield_now().await;
        #[cfg(feature = "astralane")]
        fire_v1_tip_only_inline!(d.astralane);
        tokio::task::yield_now().await;
    }

    #[cfg(feature = "astralane_quic")]
    fire_v1_tip_only!(d.astralane_quic);
    #[cfg(feature = "flash_block")]
    fire_v1_tip_only!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_v1_tip_only!(d.flash_block_quic);
    // Temporal：非 Harmonic 场景只给平台最低 tip（不吃调用方的 tip_strategy）
    #[cfg(feature = "temporal")]
    fire_v1_tip_only!(d.temporal, TEMPORAL_TIP_NON_HARMONIC);
    #[cfg(feature = "zeroslot")]
    fire_v1_tip_only!(d.zeroslot);
    #[cfg(feature = "jito")]
    fire_v1_tip_only!(d.jito);

    join_v1_builds(handles, &mut sigs).await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ── fallback_mode_v1 ──────────────────────────────────────────────────────────

/// V1 版 [`fallback_mode`]：平台组合与 tip 语义与 V0 完全一致，
/// 只把 `cu` 换成 `V1TxConfig`（with_price 那笔用调用方 `priority_fee`，no_price 那笔设 None）。
async fn fallback_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    tip_leg_gas: Option<u64>,
    memo: Option<&'static str>,
    timeout_secs: u64,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 该 leader 是否接入 GBX：串行优先组改为 Astralane -> Titan -> NodeOneQuic
    gbx: bool,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let ixs = Arc::new(ixs.to_vec());
    let mut handles = Vec::new();
    // 带 price 那笔：priority_fee 用调用方传入值
    let cfg_with_price = config;
    // 纯 tip 那笔（**不带**保底 gas）：priority_fee = None
    let cfg_no_price = V1TxConfig {
        priority_fee: None,
        ..config
    };
    // ★ 双发平台的「tip 竞价腿」：把调用方**显式声明**的保底 gas 落在这一笔上。
    //
    // 这里只做**原样透传** —— 不补默认值、不设下限、不做继承。调用方不想要 gas
    // 就传 `None`，那这一笔与改动前逐字节相同（`priority_fee = None`）。
    let cfg_tip_leg = V1TxConfig {
        priority_fee: tip_leg_gas,
        ..config
    };

    // ★ 带价腿的 tip：
    //   · 调用方是 `FixedTip`（严格 `Exact`）→ **就用它的值**，两条腿都不抬价；
    //   · 其余（Cost / tip=None）→ 保持原语义：`Ratio(1.05)` 平台门槛保底，
    //     防止带 priority_fee 的那笔因 SOL tip 不足被平台丢弃。
    let with_price_tip = match tip_strategy {
        Some(TipStrategy::Exact(n)) => Some(TipStrategy::Exact(n)),
        _ => Some(TipStrategy::Ratio(1.05)),
    };

    macro_rules! fire_v1_with_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_both {
        ($client_opt:expr, with_price: $tip1:expr, no_price: $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    t1,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    t2,
                    cfg_tip_leg,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_no_price {
        ($client_opt:expr, tip: $tip:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip($tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_both_inline {
        ($client_opt:expr, with_price: $tip1:expr, no_price: $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    t1,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    t2,
                    cfg_tip_leg,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
            }
        };
    }

    if gbx {
        // GBX leader：优先组按 Astralane -> Titan -> NodeOneQuic 串行 build+spawn，
        // 保证 Titan 在普通串行优先链里拿到一次调度，其余平台仍在下面并行。
        #[cfg(feature = "astralane")]
        fire_v1_both_inline!(
            d.astralane,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
        tokio::task::yield_now().await;
        #[cfg(feature = "titan")]
        fire_v1_both_inline!(
            d.titan,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
        tokio::task::yield_now().await;
        #[cfg(feature = "nodeone_quic")]
        fire_v1_both_inline!(
            d.nodeone_quic,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
        tokio::task::yield_now().await;
    } else {
        // 普通情况：NodeOneQuic + Astralane HTTP 先同步 build，各自 build 完立刻
        // spawn send；不等发送完成，确保高成功率通道拿到最低首响。
        #[cfg(feature = "nodeone_quic")]
        fire_v1_both_inline!(
            d.nodeone_quic,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
        // 先让 NodeOneQuic 的 send 拿到一次调度，再 build Astralane。
        tokio::task::yield_now().await;
        #[cfg(feature = "astralane")]
        fire_v1_both_inline!(
            d.astralane,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
        // 优先平台的 send 都 spawn 完后，再铺开后段并行 build。
        tokio::task::yield_now().await;
    }

    #[cfg(feature = "everstake_quic")]
    fire_v1_with_price!(d.everstake_quic, tip: with_price_tip);
    #[cfg(feature = "everstake")]
    fire_v1_with_price!(d.everstake, tip: with_price_tip);

    #[cfg(feature = "astralane_quic")]
    fire_v1_both!(d.astralane_quic,
        with_price: with_price_tip,
        no_price:   tip_strategy,
    );

    #[cfg(feature = "flash_block")]
    fire_v1_both!(d.flash_block,
        with_price: with_price_tip,
        no_price:   tip_strategy,
    );
    #[cfg(feature = "flash_block_quic")]
    fire_v1_both!(d.flash_block_quic,
        with_price: with_price_tip,
        no_price:   tip_strategy,
    );

    #[cfg(feature = "nodeone")]
    fire_v1_with_price!(d.nodeone, tip: with_price_tip);
    #[cfg(feature = "blockrazor")]
    fire_v1_with_price!(d.blockrazor, tip: with_price_tip);

    // Temporal：非 Harmonic 场景只给平台最低 tip（带 price / 纯 tip 两笔都不吃指定 tip）
    #[cfg(feature = "temporal")]
    fire_v1_both!(d.temporal,
        with_price: TEMPORAL_TIP_NON_HARMONIC,
        no_price:   TEMPORAL_TIP_NON_HARMONIC,
    );

    #[cfg(feature = "helius")]
    fire_v1_with_price!(d.helius_max, tip: with_price_tip);
    #[cfg(feature = "helius")]
    fire_v1_with_price!(d.helius_swqos, tip: with_price_tip);

    #[cfg(feature = "zeroslot")]
    fire_v1_both!(d.zeroslot,
        with_price: with_price_tip,
        no_price:   tip_strategy,
    );

    #[cfg(feature = "nextblock")]
    fire_v1_with_price!(d.nextblock, tip: with_price_tip);
    #[cfg(feature = "stellium")]
    fire_v1_with_price!(d.stellium, tip: with_price_tip);

    #[cfg(feature = "landx")]
    fire_v1_with_price!(d.landx, tip: with_price_tip);
    #[cfg(feature = "landx_udp")]
    fire_v1_with_price!(d.landx_udp, tip: with_price_tip);

    #[cfg(feature = "jito")]
    fire_v1_no_price!(d.jito, tip: tip_strategy);

    // ── P2P.org Turbo：追加 P2P 自家 Syncro 通道（带 key 的私有端点）─────────
    #[cfg(feature = "syncro")]
    if add_syncro {
        fire_v1_both!(d.syncro,
            with_price: with_price_tip,
            no_price:   tip_strategy,
        );
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;

    join_v1_builds(handles, &mut sigs).await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ══════════════════════════════════════════════════════════════════════════════
// V1 cost 语义（单预算，由各 mode 决定落地通道）
//
// 与上面 `*_mode_v1` 的**唯一区别**：
//   `*_mode_v1`  ：调用方已决定落地形式（tip_strategy + config.priority_fee）
//   `*_cost_mode_v1`：调用方只给意图（CostTxConfig.cost），落地由本函数决定
//
// 各平台落地规则（与 V0 `dispatch_with_cost` / `fallback_cost_mode` 一致）：
//   · Harmonic        → priority_fee = cost（它本就是 gas 竞价，不生成 SOL 转账）
//   · Jito / TipOnly  → tip = Absolute(cost)（这些平台靠 SOL tip 排序）
//   · Fallback 带price笔 → priority_fee = cost + tip = Ratio(tip_rate) 保底
//   · Fallback 纯tip笔   → tip = Absolute(cost)
// ══════════════════════════════════════════════════════════════════════════════

/// Harmonic 出块的 cost 语义版：`cost → priority_fee`。
///
/// Harmonic 的 `uses_tip_transfer()=false`（竞价 = priority fee），所以 `cost`
/// **全额落成 `priority_fee`**，不生成 SOL 转账。其余平台 `priority_fee=None`，`cost → tip`。
///
/// 对应 V0 [`dispatch_with_cost`] 的 `SendRoute::Harmonic` 分支
/// （那里传 `Absolute(cost)` 作 tip，由 `harmonic_mode` 内部转成 cu_price）。
async fn harmonic_cost_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    config: CostTxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    // cost 落地到 tip 通道（FireBlock 等平台靠 SOL tip）；Harmonic 内部会把它转 priority_fee
    harmonic_mode_v1(
        d,
        ixs,
        ctx,
        Some(TipStrategy::Absolute(config.cost)),
        config.as_tip_channel_config(),
        memo,
        gbx,
        timeout_secs,
    )
    .await
}

/// Jito 出块的 cost 语义版：`cost → tip`（全额）。
///
/// Jito 靠 SOL tip 排序，`priority_fee` 对排序无帮助，故 `cost` 全落 tip。
///
/// 对应 V0 [`dispatch_with_cost`] 的 `SendRoute::Jito` 分支。
async fn jito_cost_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    config: CostTxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    jito_mode_v1(
        d,
        ixs,
        ctx,
        Some(TipStrategy::Absolute(config.cost)),
        config.as_tip_channel_config(),
        memo,
        gbx,
        timeout_secs,
    )
    .await
}

/// TipOnly 出块的 cost 语义版：`cost → tip`（全额）。
///
/// 对应 V0 [`dispatch_with_cost`] 的 `SendRoute::TipOnly` 分支。
///
/// ⚠️ `tip_only_auto_v1` 内部有 `priority_fee ≤ 100_000` 的硬上限
/// （见该函数），`cost` 若超过会被 clamp —— 这是 V0 就有的行为，保持一致。
async fn tip_only_cost_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    config: CostTxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    tip_only_auto_v1(
        d,
        ixs,
        ctx,
        Some(TipStrategy::Absolute(config.cost)),
        config.as_tip_channel_config(),
        memo,
        gbx,
        timeout_secs,
    )
    .await
}

/// Fallback 出块的 cost 语义版 —— **双发**，显式区分两个通道。
///
/// 与 [`fallback_mode_v1`] 结构一致，但 tip / fee 的取值来自 cost 语义：
///
/// - **带 price 那笔**（`fire_v1_with_price!` / `fire_v1_both!` 的 with_price 笔）：
///   `priority_fee = cost` 全额，tip = `Ratio(tip_rate)`（低比例保底，
///   防止平台因 tip 不足丢弃；这正是 `tip_rate` 存在的原因）。
/// - **纯 tip 那笔**（`fire_v1_both!` 的 no_price 笔 / jito）：
///   tip = `Absolute(cost)` 全额，`priority_fee = None`。
///
/// single nonce → 全平台只有一笔上链、只付一次费，故两笔各自尽力花到 `cost`。
///
/// 对应 V0 的 [`fallback_cost_mode`]。
async fn fallback_cost_mode_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    config: CostTxConfig,
    memo: Option<&'static str>,
    timeout_secs: u64,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    // 该 leader 是否接入 GBX：串行优先组改为 Astralane -> Titan -> NodeOneQuic
    gbx: bool,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let ixs = Arc::new(ixs.to_vec());
    let mut handles = Vec::new();

    // 带 price 那笔：cost 全额 → priority_fee
    let cfg_with_price = config.as_fee_config();
    // 纯 tip 那笔：priority_fee = None，cost 全落 tip
    let cfg_no_price = config.as_tip_channel_config();

    // 两个 tip 值：带 price 那笔用低比例保底，纯 tip 那笔用全额。
    let with_price_tip = Some(TipStrategy::Ratio(config.tip_rate));
    let no_price_tip = Some(TipStrategy::Absolute(config.cost));

    macro_rules! fire_v1_with_price {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(with_price_tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_both {
        // 默认：带 price 笔用 `with_price_tip`、纯 tip 笔用 `no_price_tip`
        ($client_opt:expr $(,)?) => {
            fire_v1_both!($client_opt, with_price_tip, no_price_tip)
        };
        // 显式指定两笔的 tip 策略（Temporal 非 Harmonic 场景传两个 `None`）
        ($client_opt:expr, $tip1:expr, $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    t1,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    t2,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_no_price {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(no_price_tip, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_both_inline {
        // 默认：带 price 笔用 `with_price_tip`、纯 tip 笔用 `no_price_tip`
        ($client_opt:expr $(,)?) => {
            fire_v1_both_inline!($client_opt, with_price_tip, no_price_tip)
        };
        ($client_opt:expr, $tip1:expr, $tip2:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let t1 = opt_tip($tip1, min);
                let t2 = opt_tip($tip2, min);
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    t1,
                    cfg_with_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
                fire_v1_client(
                    c,
                    ixs.as_slice(),
                    ctx,
                    t2,
                    cfg_no_price,
                    Some(memo.unwrap_or(&*MEMO_TAG)),
                    &mut sigs,
                );
            }
        };
    }

    if gbx {
        // GBX leader：Astralane -> Titan -> NodeOneQuic 串行优先，其余平台继续并行。
        #[cfg(feature = "astralane")]
        fire_v1_both_inline!(d.astralane);
        tokio::task::yield_now().await;
        #[cfg(feature = "titan")]
        fire_v1_both_inline!(d.titan);
        tokio::task::yield_now().await;
        #[cfg(feature = "nodeone_quic")]
        fire_v1_both_inline!(d.nodeone_quic);
        tokio::task::yield_now().await;
    } else {
        // 普通情况：NodeOneQuic + Astralane HTTP 先同步 build 并立即 spawn send。
        #[cfg(feature = "nodeone_quic")]
        fire_v1_both_inline!(d.nodeone_quic);
        tokio::task::yield_now().await;
        #[cfg(feature = "astralane")]
        fire_v1_both_inline!(d.astralane);
        tokio::task::yield_now().await;
    }

    // ── 平台组合（与 fallback_mode_v1 逐项一致，只是 tip/fee 换成 cost 语义）──
    #[cfg(feature = "everstake_quic")]
    fire_v1_with_price!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    fire_v1_with_price!(d.everstake);

    #[cfg(feature = "astralane_quic")]
    fire_v1_both!(d.astralane_quic);

    #[cfg(feature = "flash_block")]
    fire_v1_both!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_v1_both!(d.flash_block_quic);

    #[cfg(feature = "nodeone")]
    fire_v1_with_price!(d.nodeone);
    #[cfg(feature = "blockrazor")]
    fire_v1_with_price!(d.blockrazor);

    // Temporal：非 Harmonic 场景只给平台最低 tip（两笔都不吃 cost 语义的 tip 值）
    #[cfg(feature = "temporal")]
    fire_v1_both!(d.temporal, TEMPORAL_TIP_NON_HARMONIC, TEMPORAL_TIP_NON_HARMONIC);

    #[cfg(feature = "helius")]
    fire_v1_with_price!(d.helius_max);
    #[cfg(feature = "helius")]
    fire_v1_with_price!(d.helius_swqos);

    #[cfg(feature = "zeroslot")]
    fire_v1_both!(d.zeroslot);

    #[cfg(feature = "nextblock")]
    fire_v1_with_price!(d.nextblock);
    #[cfg(feature = "stellium")]
    fire_v1_with_price!(d.stellium);
    #[cfg(feature = "landx")]
    fire_v1_with_price!(d.landx);
    #[cfg(feature = "landx_udp")]
    fire_v1_with_price!(d.landx_udp);

    // Jito bundle 靠 tip 排序 → 只发 no_price（全额 tip）
    #[cfg(feature = "jito")]
    fire_v1_no_price!(d.jito);

    // ── P2P.org Turbo：追加 P2P 自家 Syncro 通道（带 key 的私有端点）─────────
    #[cfg(feature = "syncro")]
    if add_syncro {
        fire_v1_both!(d.syncro);
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;

    join_v1_builds(handles, &mut sigs).await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ── tip_only_auto_v1 ──────────────────────────────────────────────────────────
/// V1 版 [`tip_only_auto`]。`priority_fee = 调用方传入值`（不超 0.0001 SOL 上限）。
async fn tip_only_auto_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    memo: Option<&'static str>,
    gbx: bool,
    timeout_secs: u64,
) -> Result<(Signature, TransactionFormat), TxConfirmError> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();

    // priority_fee 总额上限 0.0001 SOL（100_000 lamports）
    let max_fee = 100_000u64;
    let priority_fee = match config.priority_fee {
        Some(p) => p.min(max_fee),
        None => (max_fee as f64 * 0.8) as u64,
    };
    let cfg = V1TxConfig {
        priority_fee: Some(priority_fee),
        ..config
    };

    // 优先平台：放在 Helius 独立 build 之前，保证 TipOnly 路由里优先平台也是最先出的。
    if gbx {
        // GBX leader：Astralane -> Titan -> NodeOneQuic 串行优先，其余继续并行。
        #[cfg(feature = "astralane")]
        if let Some(c) = &d.astralane {
            let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
            fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
        }
        tokio::task::yield_now().await;
        #[cfg(feature = "titan")]
        if let Some(c) = &d.titan {
            let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
            fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
        }
        tokio::task::yield_now().await;
        #[cfg(feature = "nodeone_quic")]
        if let Some(c) = &d.nodeone_quic {
            let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
            fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
        }
        tokio::task::yield_now().await;
    } else {
        // 普通情况：NodeOneQuic + Astralane HTTP 先同步 build 并立即 spawn send。
        #[cfg(feature = "nodeone_quic")]
        if let Some(c) = &d.nodeone_quic {
            let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
            fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
        }
        tokio::task::yield_now().await;
        #[cfg(feature = "astralane")]
        if let Some(c) = &d.astralane {
            let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
            fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
        }
        tokio::task::yield_now().await;
    }

    // TipOnly 路由：tip 由 [`tip_only_tip`] 决定 ——
    // `FixedTip`（`Exact`）严格原样，其余策略仍按平台最低兜底。
    #[cfg(feature = "helius")]
    if let Some(c) = &d.helius_max {
        let tip = Some(tip_only_tip(tip_strategy, c.as_ref().get_min_tip_amount()));
        fire_v1_client(c, ixs, ctx, tip, cfg, Some(memo.unwrap_or(&*MEMO_TAG)), &mut sigs);
    }

    fire_all_parallel_v1(
        d,
        ixs,
        ctx,
        tip_strategy,
        cfg,
        Some(memo.unwrap_or(&*MEMO_TAG).to_string()),
        false,
        &mut sigs,
    )
    .await;
    confirm_tx(rx, sigs, timeout_secs).await
}

// ── fire_all_parallel_v1 ──────────────────────────────────────────────────────

/// V1 版 [`fire_all_parallel`]：并发 build+sign+send，用 `build_v1_tx`。
async fn fire_all_parallel_v1(
    d: &TxDispacher<impl SlotOracle>,
    ixs: &[Instruction],
    ctx: &SendContext,
    // tip 策略：`Exact`（FixedTip）严格原样，其余策略按平台最低兜底 —— 见 [`tip_only_tip`]
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    memo: Option<String>,
    // 是否追加 P2P.org Syncro 通道（`SendRoute::P2pTurbo` 时为 true）
    add_syncro: bool,
    sigs: &mut HashSet<Signature>,
) {
    use sol_tx_send::platform_clients::{BuildV1Tx, SendTx};

    let sigs_shared = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();

    macro_rules! spawn_fire_v1 {
        // 默认：tip 走 [`tip_only_tip`]（`Exact` 原样，其余按平台最低兜底）
        ($client_opt:expr $(,)?) => {
            spawn_fire_v1!($client_opt, false)
        };
        // `$min_only = true`：只给平台最低 tip（Temporal 非 Harmonic 场景用）
        ($client_opt:expr, $min_only:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let c = Arc::clone(c);
                let ixs = ixs.to_vec();
                let payer = ctx.payer.clone();
                let tip = Some(if $min_only {
                    c.get_min_tip_amount()
                } else {
                    tip_only_tip(tip_strategy, c.get_min_tip_amount())
                });
                let hash_param = ctx.hash_param.clone();
                let config = config;
                let memo = memo.clone();
                let sigs = sigs_shared.clone();
                let fired = ctx.fired.clone();
                let region = crate::region_pool::current_region();
                let slot = crate::region_pool::current_slot();
                let key_profile = crate::channel_pool::current_key_profile();
                let trace = ctx.trace.clone();
                handles.push(tokio::spawn(crate::channel_pool::with_send_scope(
                    region,
                    key_profile.clone(),
                    async move {
                        let memo_ref: Option<&str> = memo.as_deref();
                        let memo_vec: Option<Vec<&str>> = memo_ref.map(|m| vec![m]);
                        let trace_build_start = trace.as_ref().map(|t| t.clock().now());
                        match c.build_v1_tx(&ixs, &payer, &tip, &hash_param, config, memo_vec) {
                            Ok(env) => {
                                let sig = env.sig();
                                let tx = env.inner_tx().clone();
                                if let (Some(trace), Some(start)) = (&trace, trace_build_start) {
                                    trace.record_build(sig, trace.clock().now().saturating_sub(start));
                                }
                                if let (Some(trace), Some(limit)) = (&trace, config.compute_unit_limit) {
                                    trace.record_cu_limit(sig, limit);
                                }
                                if let Some(trace) = &trace {
                                    trace.record_platform(sig, c.to_string());
                                }
                                log::info!(
                                    "[par-v1] 🚀 {} slot={:?} region_hint={:?} tip={:?} config={:?} sig={}",
                                    c,
                                    slot,
                                    region,
                                    tip,
                                    config,
                                    sig
                                );
                                sigs.lock().unwrap().push(sig);
                                if let Some(hook) = &fired {
                                    hook(sig);
                                }
                                let sender = Arc::clone(&c);
                                let key_profile_for_send = key_profile.clone();
                                tokio::spawn(async move {
                                    let send_t0 = std::time::Instant::now();
                                    let send_clock_start = trace.as_ref().map(|t| t.clock().now());
                                    let timing_hook = trace.as_ref().map(|trace| {
                                        let trace = trace.clone();
                                        std::sync::Arc::new(move |elapsed: std::time::Duration, source: sol_tx_send::http_timing::SendTimingSource| {
                    trace.record_send(sig, elapsed, source.into())
                })
                                            as sol_tx_send::http_timing::SendTimingHook
                                    });
                                    let send_fut =
                                        crate::channel_pool::with_send_scope(region, key_profile_for_send, sender.send_tx(&tx));
                                    let res = match timing_hook {
                                        Some(hook) => sol_tx_send::http_timing::with_send_timing_hook(Some(hook), send_fut).await,
                                        None => send_fut.await,
                                    };
                                    if let Some(trace) = &trace {
                                        let fallback = send_clock_start
                                            .map(|start| trace.clock().now().saturating_sub(start))
                                            .unwrap_or_else(|| send_t0.elapsed());
                                        trace.record_send_if_absent(sig, fallback);
                                    }
                                    if let Err(e) = res {
                                        log::error!(
                                            "[par-v1] {} send failed: {} (slot={:?} region_hint={:?} tip={:?} sig={})",
                                            sender,
                                            e,
                                            slot,
                                            region,
                                            tip,
                                            sig
                                        );
                                    }
                                });
                            }
                            Err(e) => {
                                log::error!(
                                    "[par-v1] {} build: {} (slot={:?} region_hint={:?} tip={:?} config={:?})",
                                    c,
                                    e,
                                    slot,
                                    region,
                                    tip,
                                    config
                                );
                            }
                        }
                    },
                )));
            }
        };
    }

    #[cfg(feature = "everstake_quic")]
    spawn_fire_v1!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    spawn_fire_v1!(d.everstake);
    #[cfg(feature = "astralane_quic")]
    spawn_fire_v1!(d.astralane_quic);
    #[cfg(feature = "flash_block")]
    spawn_fire_v1!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    spawn_fire_v1!(d.flash_block_quic);
    // Temporal：只给平台最低 tip（本函数只服务非 Harmonic 的 TipOnly 路径）
    #[cfg(feature = "temporal")]
    spawn_fire_v1!(d.temporal, true);
    #[cfg(feature = "zeroslot")]
    spawn_fire_v1!(d.zeroslot);
    #[cfg(feature = "nodeone")]
    spawn_fire_v1!(d.nodeone);
    #[cfg(feature = "blockrazor")]
    spawn_fire_v1!(d.blockrazor);
    #[cfg(feature = "helius")]
    spawn_fire_v1!(d.helius_max);
    #[cfg(feature = "helius")]
    spawn_fire_v1!(d.helius_swqos);
    #[cfg(feature = "nextblock")]
    spawn_fire_v1!(d.nextblock);
    #[cfg(feature = "stellium")]
    spawn_fire_v1!(d.stellium);
    #[cfg(feature = "landx")]
    spawn_fire_v1!(d.landx);
    #[cfg(feature = "landx_udp")]
    spawn_fire_v1!(d.landx_udp);

    // P2P.org Turbo：追加 Syncro 通道
    #[cfg(feature = "syncro")]
    if add_syncro {
        spawn_fire_v1!(d.syncro);
    }
    #[cfg(not(feature = "syncro"))]
    let _ = add_syncro;

    for h in handles {
        let _ = h.await;
    }
    for sig in sigs_shared.lock().unwrap().iter() {
        sigs.insert(*sig);
    }
}

// ── dispatch_cheap_v1 ─────────────────────────────────────────────────────────

/// V1 版 [`dispatch_cheap`]：平台组合与 V0 一致。
pub(crate) async fn dispatch_cheap_v1<O: SlotOracle>(
    d: &TxDispacher<O>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip_strategy: Option<TipStrategy>,
    config: V1TxConfig,
    timeout_secs: u64,
) -> anyhow::Result<(Signature, TransactionFormat)> {
    let rx = tx_result_channel::subscribe();
    let mut sigs = HashSet::new();
    let ixs = Arc::new(ixs.to_vec());
    let mut handles = Vec::new();

    macro_rules! fire_v1_cheap {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(tip_strategy, min);
                handles.push(spawn_fire_v1_client(
                    Arc::clone(c),
                    Arc::clone(&ixs),
                    ctx.clone(),
                    tip,
                    config,
                    Some(&*MEMO_TAG),
                    1,
                ));
            }
        };
    }

    macro_rules! fire_v1_cheap_inline {
        ($client_opt:expr $(,)?) => {
            if let Some(c) = &$client_opt {
                let min = c.as_ref().get_min_tip_amount();
                let tip = opt_tip(tip_strategy, min);
                fire_v1_client(c, ixs.as_slice(), ctx, tip, config, Some(&*MEMO_TAG), &mut sigs);
            }
        };
    }

    // 优先平台：NodeOneQuic + Astralane HTTP 先同步 build 并立即 spawn send。
    #[cfg(feature = "nodeone_quic")]
    fire_v1_cheap_inline!(d.nodeone_quic);
    tokio::task::yield_now().await;
    #[cfg(feature = "astralane")]
    fire_v1_cheap_inline!(d.astralane);
    tokio::task::yield_now().await;

    #[cfg(feature = "everstake_quic")]
    fire_v1_cheap!(d.everstake_quic);
    #[cfg(feature = "everstake")]
    fire_v1_cheap!(d.everstake);
    #[cfg(feature = "astralane_quic")]
    fire_v1_cheap!(d.astralane_quic);
    #[cfg(feature = "flash_block")]
    fire_v1_cheap!(d.flash_block);
    #[cfg(feature = "flash_block_quic")]
    fire_v1_cheap!(d.flash_block_quic);
    #[cfg(feature = "jito")]
    fire_v1_cheap!(d.jito);

    join_v1_builds(handles, &mut sigs).await;
    confirm_tx(rx, sigs, timeout_secs).await.map_err(anyhow::Error::new)
}

#[cfg(test)]
mod tests {
    use super::{opt_tip, tip_only_tip};
    use crate::TipStrategy;

    /// 平台最低 tip 取 HeliusMax / ZeroSlot / Temporal 那一档：0.001 SOL
    const MIN_1M: u64 = 1_000_000;

    /// **FixedTip（`Exact`）的 tip 在任何通道都不会被抬高。**
    #[test]
    fn opt_tip_exact_is_never_raised() {
        // 低于平台最低 → 原样
        assert_eq!(opt_tip(Some(TipStrategy::Exact(100_000)), MIN_1M), Some(100_000));
        // 高于平台最低 → 原样，也不被压缩
        assert_eq!(opt_tip(Some(TipStrategy::Exact(1_500_000)), MIN_1M), Some(1_500_000));
        // 0 就是 0
        assert_eq!(opt_tip(Some(TipStrategy::Exact(0)), MIN_1M), Some(0));
        // tip = None → 平台默认，策略本身不产生值
        assert_eq!(opt_tip(None, MIN_1M), None);
    }

    /// 非 `Exact`（竞价意图 `Absolute` / `Ratio`）保持原语义：至少平台最低 × 1.02。
    #[test]
    fn opt_tip_non_exact_still_floors_at_platform_min() {
        assert_eq!(opt_tip(Some(TipStrategy::Absolute(100_000)), MIN_1M), Some(1_020_000));
        assert_eq!(opt_tip(Some(TipStrategy::Ratio(1.05)), MIN_1M), Some(1_050_000));
    }

    /// TipOnly 路由：`Exact` 原样，其余策略按平台最低兜底（含 `None` 的 5000 默认）。
    #[test]
    fn tip_only_tip_exact_is_never_raised() {
        assert_eq!(tip_only_tip(Some(TipStrategy::Exact(100_000)), MIN_1M), 100_000);
        assert_eq!(tip_only_tip(Some(TipStrategy::Exact(0)), MIN_1M), 0);
        assert_eq!(tip_only_tip(Some(TipStrategy::Absolute(100_000)), MIN_1M), MIN_1M);
        assert_eq!(tip_only_tip(None, MIN_1M), MIN_1M);
        assert_eq!(tip_only_tip(None, 1_000), 5_000);
    }
}
