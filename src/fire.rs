//! fire — 单平台 build + fire-and-forget 辅助函数。
//!
//! 核心技巧：在 block 内 build（持有 &C 借用），提取 sig + b64，
//! block 结束时 TxEnvelope 被 drop（借用释放），再 Arc::clone 用于 spawn。
//! 这样避免了 TxEnvelope<'a, C> 的 'a 生命周期跨 spawn 边界问题。

use hashbrown::HashSet;
use sol_tx_send::platform_clients::{BuildTx, BuildV0Tx, BuildV1Tx, HashParam, Region, SendTx, V1TxConfig};
use solana_sdk::{
    instruction::Instruction,
    message::AddressLookupTableAccount,
    signature::{Keypair, Signature},
    transaction::VersionedTransaction,
};
use std::{fmt::Display, sync::Arc};

use crate::channel_pool::KeyProfile;
use crate::context::SendContext;

/// V0 的 `(cu_limit, cu_price)` → 总优先费 lamports（两项都有时才算）。
pub(crate) fn v0_gas_lamports(cu: (Option<u32>, Option<u64>)) -> Option<u64> {
    match cu {
        (Some(limit), Some(price)) => Some((limit as u64).saturating_mul(price) / 1_000_000),
        _ => None,
    }
}

/// 把一个已经 build 好的 V1 交易交给发送任务。
///
/// 发送任务沿用 `fire_v1_client` 的 task-local 上下文（region / key profile）、
/// trace 计时与 fallback 语义；返回的 JoinHandle 只用于测试/收尾，实际调用方
/// 不等待它（confirm 走 `tx_result_channel`）。
fn spawn_v1_send<C>(
    sender: Arc<C>,
    tx: VersionedTransaction,
    sig: Signature,
    trace: Option<crate::trace::SendTrace>,
    platform: String,
    region: Option<Region>,
    key_profile: Option<KeyProfile>,
    slot: Option<u64>,
    tip: Option<u64>,
    config: V1TxConfig,
    build_elapsed: std::time::Duration,
) -> tokio::task::JoinHandle<()>
where
    C: SendTx + Display + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let send_t0 = std::time::Instant::now();
        let send_clock_start = trace.as_ref().map(|t| t.clock().now());
        let timing_hook = trace.as_ref().map(|trace| {
            let trace = trace.clone();
            std::sync::Arc::new(
                move |elapsed: std::time::Duration, source: sol_tx_send::http_timing::SendTimingSource| {
                    trace.record_send(sig, elapsed, source.into())
                },
            ) as sol_tx_send::http_timing::SendTimingHook
        });
        let send_fut = crate::channel_pool::with_send_scope(region, key_profile, sender.send_tx(&tx));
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
                "[fire-v1] {} send failed: {} (slot={:?} region_hint={:?} tip={:?} sig={})",
                sender,
                e,
                slot,
                region,
                tip,
                sig
            );
        }
        // info 级别每个平台只保留上面一条完整日志；发送耗时放 debug。
        log::debug!(
            "📤 [send-v1] platform={platform} slot={slot:?} region_hint={region:?} tip={tip:?} config={config:?} sig={sig} 构建耗时:{build_elapsed:?} 发送耗时:{:?}",
            send_t0.elapsed()
        );
    })
}

/// **并行版** `fire_v1_client`：把 build 放进独立 task，build 完立刻再 spawn
/// 发送任务后返回签名。
///
/// 用于一次发送要 build 多个平台/leg 的场景。调用方在所有 `spawn` 都提交后
/// 再统一 await 收集签名，因此 N 笔 build 的 wall time 是 max 而不是 sum。
/// `send_times` > 1 时复用同一笔已签名交易（Harmonic 重复投递），只 build/sign 一次。
///
/// 注意：build task 必须同时重新 scope region + key profile，否则
/// `ChannelPool::current()` 会退回 own region / 默认 key，与发送阶段选中的实例不一致。
pub(crate) fn spawn_fire_v1_client<C>(
    client: Arc<C>,
    ixs: Arc<Vec<Instruction>>,
    ctx: SendContext,
    tip: Option<u64>,
    config: V1TxConfig,
    memo: Option<&'static str>,
    send_times: usize,
) -> tokio::task::JoinHandle<Option<Signature>>
where
    C: BuildV1Tx + BuildTx + SendTx + Display + Sync + Send + 'static,
{
    let region = crate::region_pool::current_region();
    let key_profile = crate::channel_pool::current_key_profile();
    let slot = crate::region_pool::current_slot();

    tokio::spawn(crate::channel_pool::with_send_scope(
        region,
        key_profile.clone(),
        async move {
            let trace = ctx.trace.clone();
            let trace_build_start = trace.as_ref().map(|t| t.clock().now());
            let build_t0 = std::time::Instant::now();
            let (sig, tx) = {
                let memo_vec = memo.map(|m| vec![m]);
                match client.build_v1_tx(ixs.as_slice(), &ctx.payer, &tip, &ctx.hash_param, config, memo_vec) {
                    Ok(env) => {
                        let sig = env.sig();
                        let tx = env.inner_tx().clone();
                        (sig, tx)
                    }
                    Err(e) => {
                        log::error!(
                            "[par-v1] {} build failed: {} (slot={:?} region_hint={:?} tip={:?} config={:?})",
                            client,
                            e,
                            slot,
                            region,
                            tip,
                            config
                        );
                        return None;
                    }
                }
            };
            let build_elapsed = build_t0.elapsed();
            if let (Some(trace), Some(start)) = (&trace, trace_build_start) {
                trace.record_build(sig, trace.clock().now().saturating_sub(start));
            }
            if let (Some(trace), Some(limit)) = (&trace, config.compute_unit_limit) {
                trace.record_cu_limit(sig, limit);
            }
            if let Some(trace) = &trace {
                trace.record_platform(sig, client.to_string());
            }

            ctx.notify_fired(sig);
            let platform = client.to_string();
            log::info!(
                "[par-v1] 🚀 {platform} slot={slot:?} region_hint={region:?} tip={tip:?} config={config:?} sig={sig} build={build_elapsed:?} warm={}",
                crate::warm::phase_tag()
            );

            // 常见路径 send_times=1：直接 move tx，避免多发一次 VersionedTransaction clone。
            // 只有 Harmonic 这种同一签名的重复投递才 clone（最后一次仍 move）。
            let n = send_times.max(1);
            let mut tx = Some(tx);
            for i in 0..n {
                let t = if i + 1 == n {
                    tx.take().expect("tx available")
                } else {
                    tx.as_ref().expect("tx available").clone()
                };
                let _ = spawn_v1_send(
                    Arc::clone(&client),
                    t,
                    sig,
                    trace.clone(),
                    platform.clone(),
                    region,
                    key_profile.clone(),
                    slot,
                    tip,
                    config,
                    build_elapsed,
                );
            }
            Some(sig)
        },
    ))
}

/// 对某个平台发起一次 fire-and-forget 发送，将 sig 插入 `sigs`。
///
/// - `tip`：`None` 走平台最低 tip；`Some(0)` 完全不加 tip 指令。
/// - `cu`：`(cu_limit, cu_price)`，`None` 表示不设。
pub fn fire_client<C>(
    client: &Arc<C>,
    ixs: &[Instruction],
    payer: &Arc<Keypair>,
    tip: Option<u64>,
    hash_param: &HashParam,
    cu: &(Option<u32>, Option<u64>),
    alt: &Arc<Vec<AddressLookupTableAccount>>,
    // 可选：签名已就绪回调（V0 单笔路径也要报，见 `crate::FiredHook`）
    fired: Option<&crate::FiredHook>,
    trace: Option<&crate::trace::SendTrace>,
    memo: Option<&str>,
    sigs: &mut HashSet<Signature>,
) where
    C: BuildV0Tx + BuildTx + SendTx + Display + Sync + Send + 'static,
{
    // ① build（借用 *client），提取 sig + tx，TxEnvelope 在 block 尾部 drop
    let region = crate::region_pool::current_region();
    // key profile 同样是 task-local，必须带进 spawn 出来的发送 task；否则 alt key
    // 只在 build 阶段生效、真正 send 时退回默认 key（而且无声无息）。
    let key_profile = crate::channel_pool::current_key_profile();
    let slot = crate::region_pool::current_slot();
    let cu_params = *cu;
    let gas_lamports = v0_gas_lamports(cu_params);
    let trace = trace.cloned();
    let trace_build_start = trace.as_ref().map(|t| t.clock().now());
    let build_t0 = std::time::Instant::now();
    let (sig, tx) = {
        let memo_vec: Option<Vec<&str>> = memo.map(|m| vec![m]);
        match client.build_v0_tx(ixs, payer, &tip, hash_param, &cu_params, alt, memo_vec) {
            Ok(env) => {
                let sig = env.sig();
                let tx = env.inner_tx().clone();
                (sig, tx)
                // env dropped here → 借用释放
            }
            Err(e) => {
                log::error!(
                    "[fire] {} build failed: {} (slot={:?} region_hint={:?} tip={:?} cu={:?})",
                    client,
                    e,
                    slot,
                    region,
                    tip,
                    cu_params
                );
                return;
            }
        }
    };
    let build_elapsed = build_t0.elapsed();
    if let (Some(trace), Some(start)) = (&trace, trace_build_start) {
        trace.record_build(sig, trace.clock().now().saturating_sub(start));
    }

    // ② 借用已释放，可以 clone Arc
    sigs.insert(sig);
    if let Some(hook) = fired {
        hook(sig);
    }
    log::info!(
        "[fire] 🚀 {} slot={:?} region_hint={:?} tip={:?} cu={:?} gas_lamports={:?} sig={} build={:?} warm={}",
        client,
        slot,
        region,
        tip,
        cu_params,
        gas_lamports,
        sig,
        build_elapsed,
        crate::warm::phase_tag()
    );

    let sender = Arc::clone(client);
    let platform = client.to_string();
    // 把当前任务的目标入口地区**显式带进 spawn 出来的 task**：task-local 不会跨
    // `tokio::spawn` 继承，不重新 scope 的话 RegionPool 只会看到 None 并退回 own。
    tokio::spawn(async move {
        let send_t0 = std::time::Instant::now();
        let send_clock_start = trace.as_ref().map(|t| t.clock().now());
        let timing_hook = trace.as_ref().map(|trace| {
            let trace = trace.clone();
            std::sync::Arc::new(
                move |elapsed: std::time::Duration, source: sol_tx_send::http_timing::SendTimingSource| {
                    trace.record_send(sig, elapsed, source.into())
                },
            ) as sol_tx_send::http_timing::SendTimingHook
        });
        let send_fut = crate::channel_pool::with_send_scope(region, key_profile, sender.send_tx(&tx));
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
                "[fire] {} send failed: {} (slot={:?} region_hint={:?} tip={:?} sig={})",
                sender,
                e,
                slot,
                region,
                tip,
                sig
            );
        }
        // ③ 发送耗时只放 debug：info 级别每个平台只保留上面一条完整日志，避免刷屏。
        log::debug!(
            "📤 [send] platform={platform} slot={slot:?} region_hint={region:?} tip={tip:?} cu={cu_params:?} gas_lamports={gas_lamports:?} sig={sig} 构建耗时:{build_elapsed:?} 发送耗时:{:?}",
            send_t0.elapsed()
        );
    });
}

/// V1 版本的 `fire_client`。
///
/// 与 V0 版的差异只在**构建参数**：
/// - 没有 `cu: (limit, price)` → 改为 `config: V1TxConfig`（CU 上限 + priority fee 等）
/// - **不读 `ctx.alt`** → V1 不支持地址查找表，账户全部内联（故本函数收
///   [`SendContext`] 只为统一接口风格，ALT 部分被忽略）
///
/// 发送路径完全一致（`SendTx::send_tx` 接收的都是 `VersionedTransaction`）。
pub fn fire_v1_client<C>(
    client: &Arc<C>,
    ixs: &[Instruction],
    ctx: &SendContext,
    tip: Option<u64>,
    config: V1TxConfig,
    memo: Option<&str>,
    sigs: &mut HashSet<Signature>,
) where
    C: BuildV1Tx + BuildTx + SendTx + Display + Sync + Send + 'static,
{
    // 只取 `payer` / `hash_param`；`ctx.alt` 在 V1 下无意义，忽略。
    let payer = &ctx.payer;
    let hash_param = &ctx.hash_param;

    // ① build（借用 *client），提取 sig + tx，TxEnvelope 在 block 尾部 drop
    let region = crate::region_pool::current_region();
    let key_profile = crate::channel_pool::current_key_profile();
    let slot = crate::region_pool::current_slot();
    let trace = ctx.trace.clone();
    let trace_build_start = trace.as_ref().map(|t| t.clock().now());
    let build_t0 = std::time::Instant::now();
    let (sig, tx) = {
        let memo_vec: Option<Vec<&str>> = memo.map(|m| vec![m]);
        match client.build_v1_tx(ixs, payer, &tip, hash_param, config, memo_vec) {
            Ok(env) => {
                let sig = env.sig();
                let tx = env.inner_tx().clone();
                (sig, tx)
                // env dropped here → 借用释放
            }
            Err(e) => {
                log::error!(
                    "[fire-v1] {} build failed: {} (slot={:?} region_hint={:?} tip={:?} config={:?})",
                    client,
                    e,
                    slot,
                    region,
                    tip,
                    config
                );
                return;
            }
        }
    };
    let build_elapsed = build_t0.elapsed();
    if let (Some(trace), Some(start)) = (&trace, trace_build_start) {
        trace.record_build(sig, trace.clock().now().saturating_sub(start));
    }
    if let (Some(trace), Some(limit)) = (&trace, config.compute_unit_limit) {
        trace.record_cu_limit(sig, limit);
    }
    if let Some(trace) = &trace {
        trace.record_platform(sig, client.to_string());
    }

    // ② 借用已释放，可以 clone Arc
    sigs.insert(sig);
    ctx.notify_fired(sig);
    log::info!(
        "[fire-v1] 🚀 {} slot={:?} region_hint={:?} tip={:?} config={:?} sig={} build={:?} warm={}",
        client,
        slot,
        region,
        tip,
        config,
        sig,
        build_elapsed,
        crate::warm::phase_tag()
    );

    let _ = spawn_v1_send(
        Arc::clone(client),
        tx,
        sig,
        trace,
        client.to_string(),
        region,
        key_profile,
        slot,
        tip,
        config,
        build_elapsed,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use sol_tx_send::platform_clients::PlatformName;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestPlatform {
        name: &'static str,
        tip: solana_sdk::pubkey::Pubkey,
        sends: Arc<AtomicUsize>,
    }

    impl Display for TestPlatform {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.name)
        }
    }

    impl BuildTx for TestPlatform {
        fn get_tip_address(&self) -> solana_sdk::pubkey::Pubkey {
            self.tip
        }
        fn get_min_tip_amount(&self) -> u64 {
            1
        }
        fn platform(&self) -> PlatformName {
            PlatformName::FlashBlock
        }
        fn tip_recvs(&self) -> Vec<solana_sdk::pubkey::Pubkey> {
            vec![self.tip]
        }
    }

    impl BuildV1Tx for TestPlatform {}

    #[async_trait::async_trait]
    impl SendTx for TestPlatform {
        async fn send_tx(&self, _tx: &VersionedTransaction) -> Result<(), String> {
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_builds_collect_sigs_and_repeat_send() {
        let sends = Arc::new(AtomicUsize::new(0));
        let make = |name, sends: Arc<AtomicUsize>| {
            Arc::new(TestPlatform {
                name,
                tip: solana_sdk::pubkey::Pubkey::new_unique(),
                sends,
            })
        };
        let p1 = make("p1", Arc::clone(&sends));
        let p2 = make("p2", Arc::clone(&sends));
        let ctx = SendContext::new(
            Arc::new(Keypair::new()),
            HashParam::Blockhash(solana_sdk::hash::Hash::new_from_array([9u8; 32])),
            Arc::new(Vec::new()),
        );
        let ixs: Arc<Vec<Instruction>> = Arc::new(Vec::new());

        let h1 = spawn_fire_v1_client(
            Arc::clone(&p1),
            Arc::clone(&ixs),
            ctx.clone(),
            Some(1_000),
            V1TxConfig::default(),
            Some("test"),
            2,
        );
        let h2 = spawn_fire_v1_client(
            Arc::clone(&p2),
            Arc::clone(&ixs),
            ctx,
            Some(1_000),
            V1TxConfig::default(),
            Some("test"),
            2,
        );
        let (r1, r2) = tokio::join!(h1, h2);
        let s1 = r1.expect("join p1").expect("build p1");
        let s2 = r2.expect("join p2").expect("build p2");
        assert_ne!(s1, s2, "不同 tip 地址应产生不同签名");

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while sends.load(Ordering::SeqCst) < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("两次 build 各 send_times=2，应有 4 次发送");
    }
}
