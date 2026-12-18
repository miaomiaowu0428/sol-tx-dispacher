//! SendContext — 发送所需的账户 / hash 上下文。
//!
//! ⚠️ **这是统一的发送上下文**：新代码一律用 [`SendContext`]（配 [`crate::TxDispacher`]），
//! 不要再新写各 crate 私有的发送上下文类型。
//! （老代码里的 `trade-solana-impl::send_utils::TxSenderContext` 是同一套字段的早期版本，
//!   已存在的调用点保留不动，新写的直接用这里。）

use crate::channel_pool::KeyProfile;
use crate::trace::SendTrace;
use sol_tx_send::platform_clients::HashParam;
use solana_sdk::signature::Signature;
use solana_sdk::{message::AddressLookupTableAccount, pubkey::Pubkey, signature::Keypair, signer::Signer};
use std::sync::Arc;

/// 「签名已生成、即将发出」回调。
///
/// 每 build 出一笔要发的交易就回调一次（**同一批可能回调多次**：全平台广播时每个通道
/// 的 tip 不同 → 交易不同 → 签名不同）。用途是让调用方拿到**本次发送真正持有的签名集合**，
/// 从而能精确认领「链上这笔是不是我发的」——
/// 见 [`SendContext::with_fired`]。
///
/// ⚠️ 回调在**发送热路径**上同步执行：只允许做「塞进一个 HashSet」这种量级的事，
/// 绝不能 await / 加锁等待 / 打日志刷屏。
pub type FiredHook = Arc<dyn Fn(Signature) + Send + Sync>;

/// 发送上下文：payer、hash（nonce / blockhash）、ALT、可选的 key profile、可选的签名回调。
#[derive(Clone)]
pub struct SendContext {
    pub payer: Arc<Keypair>,
    pub hash_param: HashParam,
    /// 地址查找表（无 ALT 时传 `Arc::new(vec![])`）
    pub alt: Arc<Vec<AddressLookupTableAccount>>,
    /// 这次发送用哪组平台 key；`None` = 默认 key。
    ///
    /// 由 [`SendContext::with_key_profile`] 设置，`send*` 入口会自动把它 scope 进
    /// 本次发送（见 `channel_pool` 模块）。**只影响本次调用**，不改全局状态，
    /// 也不影响保活。
    pub key_profile: Option<KeyProfile>,
    /// 本次发送的签名回调（见 [`FiredHook`]）。**默认 `None`，不改变任何现有行为**。
    ///
    /// 覆盖：V0/V1 单笔（`fire_client` / `fire_v1_client`）、全平台广播
    /// （`fire_all_parallel*` 的 inline build）、`send_tip_window` 的每一轮、
    /// 以及 `MultiBundleSender*`（`.with_fired()` 设置后，在并发发送收齐签名、
    /// **进入确认之前**回调）。
    pub fired: Option<FiredHook>,
    /// 本次买入发送链路追踪（见 [`SendTrace`]）。默认 `None`，不改变任何现有行为。
    pub trace: Option<SendTrace>,
}

impl SendContext {
    pub fn new(payer: Arc<Keypair>, hash_param: HashParam, alt: Arc<Vec<AddressLookupTableAccount>>) -> Self {
        Self {
            payer,
            hash_param,
            alt,
            key_profile: None,
            fired: None,
            trace: None,
        }
    }

    /// 设置「签名已生成、即将发出」回调，返回新 ctx（**opt-in**）。
    ///
    /// 典型用途：策略侧要「第一时间」知道本次发送到底持有哪些签名，好让链上监听只认领
    /// 自己发出去的交易（见 [`FiredHook`] 与 pumpswap-snipe 的 `CreateIpfsSellSession`）。
    /// 不设（默认）时整条发送链路与加这个字段之前逐字一致。
    pub fn with_fired(mut self, hook: FiredHook) -> Self {
        self.fired = Some(hook);
        self
    }

    /// 挂上本次买入链路追踪，返回新 ctx（**opt-in**）。
    pub fn with_trace(mut self, trace: SendTrace) -> Self {
        self.trace = Some(trace);
        self
    }

    /// 本次 build 出的签名已就绪 —— 通知回调（没设就是空操作）。
    #[inline]
    pub fn notify_fired(&self, sig: Signature) {
        if let Some(hook) = &self.fired {
            hook(sig);
        }
    }

    /// 让**这次发送**改用某个备用 key profile（如 `"alt"`），返回新 ctx。
    ///
    /// 只覆盖该 profile 里真正配了 key 的平台，其余平台继续用默认 key
    /// （见 `channel_pool` 模块的「稀疏覆盖」）。典型用法：
    ///
    /// ```rust,ignore
    /// let alt_ctx = ctx.with_key_profile("alt");
    /// dispacher.send_v1(&ixs, &alt_ctx, slot, cfg, 60).await?;
    /// // 别处继续 dispacher.send_v1(&ixs, &ctx, ..) 走默认 key
    /// ```
    pub fn with_key_profile(mut self, profile: impl Into<KeyProfile>) -> Self {
        self.key_profile = Some(profile.into());
        self
    }

    /// 去掉 key profile，回到默认 key。
    pub fn without_key_profile(mut self) -> Self {
        self.key_profile = None;
        self
    }

    /// 使用 nonce 账户构建，自动查询最新 hash（**不带 ALT**）。
    pub async fn from_nonce(payer: Arc<Keypair>, nonce_account: Pubkey) -> Self {
        Self::from_nonce_with_alts(payer, nonce_account, Vec::new()).await
    }

    /// 使用 nonce 账户构建，自动查询最新 hash，并带上**已加载好的** ALT。
    ///
    /// ALT 账户由调用方自己加载 —— 各进程的 ALT 来源不同（环境变量 / DB / 链上拉取），
    /// 本 crate 不该知道这些。这里只负责按 `key` **去重**后装进上下文。
    pub async fn from_nonce_with_alts(
        payer: Arc<Keypair>,
        nonce_account: Pubkey,
        alts: impl IntoIterator<Item = AddressLookupTableAccount>,
    ) -> Self {
        let hash = nonce_cache::get_nonce_hash(nonce_account).await;
        let (alt, _) = merge_alts(&[], alts);
        Self {
            hash_param: HashParam::NonceAccount {
                account: nonce_account,
                authority: payer.pubkey(),
                hash,
            },
            payer,
            alt: Arc::new(alt),
            key_profile: None,
            fired: None,
            trace: None,
        }
    }

    /// 使用最新 blockhash 构建（适合时延不敏感场景，**不带 ALT**）。
    pub async fn from_blockhash(
        payer: Arc<Keypair>,
        rpc: &solana_client::nonblocking::rpc_client::RpcClient,
    ) -> anyhow::Result<Self> {
        Self::from_blockhash_with_alts(payer, rpc, Vec::new()).await
    }

    /// 使用最新 blockhash 构建，并带上**已加载好的** ALT。
    pub async fn from_blockhash_with_alts(
        payer: Arc<Keypair>,
        rpc: &solana_client::nonblocking::rpc_client::RpcClient,
        alts: impl IntoIterator<Item = AddressLookupTableAccount>,
    ) -> anyhow::Result<Self> {
        let hash = rpc.get_latest_blockhash().await?;
        let (alt, _) = merge_alts(&[], alts);
        Ok(Self {
            hash_param: HashParam::Blockhash(hash),
            payer,
            alt: Arc::new(alt),
            key_profile: None,
            fired: None,
            trace: None,
        })
    }

    /// 追加一批 ALT，返回**实际新增**的数量。
    ///
    /// 典型用法：`dex-router` 的 `RouteResponse.alts` 是「这一跳归哪些 ALT 管」，
    /// 拿回来直接 `ctx.add_alt(route.alts.iter().cloned())` 就能把它的账户 key
    /// 压进查找表 —— V0 有 1232 字节上限，两跳合一的交易光 key 就 ~1.4KB。
    ///
    /// 按 [`AddressLookupTableAccount::key`] 去重：已存在的（含构造时装的）
    /// 和**本批内重复**的都跳过；顺序保持「已有的在前、新加的在后」。
    pub fn add_alt(&mut self, alts: impl IntoIterator<Item = AddressLookupTableAccount>) -> usize {
        let (merged, added) = merge_alts(&self.alt, alts);
        if added > 0 {
            self.alt = Arc::new(merged);
        }
        added
    }

    /// [`Self::add_alt`] 的链式版本。
    pub fn with_alts(mut self, alts: impl IntoIterator<Item = AddressLookupTableAccount>) -> Self {
        self.add_alt(alts);
        self
    }
}

/// 合并两组 ALT：按 `key` 去重（已有优先，顺序 = 已有在前、新增在后）。
///
/// 返回 `(合并结果, 新增数)`。纯函数，方便测试。
pub fn merge_alts(
    existing: &[AddressLookupTableAccount],
    new: impl IntoIterator<Item = AddressLookupTableAccount>,
) -> (Vec<AddressLookupTableAccount>, usize) {
    let mut seen: hashbrown::HashSet<Pubkey> = existing.iter().map(|a| a.key).collect();
    let mut merged = existing.to_vec();
    let mut added = 0usize;
    for a in new {
        if !seen.insert(a.key) {
            continue; // 已存在（含本批内重复）
        }
        merged.push(a);
        added += 1;
    }
    (merged, added)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::hash::Hash;

    fn mk_alt(n: usize) -> AddressLookupTableAccount {
        AddressLookupTableAccount {
            key: Pubkey::new_unique(),
            addresses: (0..n).map(|_| Pubkey::new_unique()).collect(),
        }
    }

    /// 签名回调是 **opt-in**：不设时 `notify_fired` 是空操作（老行为逐字不变）；
    /// 设了就把每一笔 build 出来的签名都吐出去（全平台广播会有多个）。
    #[test]
    fn fired_hook_is_opt_in_and_fans_out() {
        use std::sync::atomic::{AtomicUsize, Ordering as Ao};

        let payer = Arc::new(Keypair::new());
        let bogus = Signature::from([3u8; 64]);
        let ctx = SendContext::new(payer, HashParam::Blockhash(Hash::default()), Arc::new(vec![]));

        // 没设回调：直接调用不 panic、不改变任何状态
        ctx.notify_fired(bogus);

        let n = Arc::new(AtomicUsize::new(0));
        let n2 = Arc::clone(&n);
        let ctx = ctx.with_fired(Arc::new(move |_sig: Signature| {
            n2.fetch_add(1, Ao::SeqCst);
        }));
        ctx.notify_fired(Signature::default());
        ctx.notify_fired(bogus);
        assert_eq!(n.load(Ao::SeqCst), 2, "每笔签名都要回调一次");
    }

    #[test]
    fn merge_alts_dedups_by_key_and_keeps_order() {
        let a = mk_alt(2);
        let b = mk_alt(3);
        let (merged, added) = merge_alts(&[a.clone()], [a.clone(), b.clone()]);
        assert_eq!(added, 1, "已存在的重复项不该计入新增");
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].key, a.key, "已有的必须排在新加的之前");
        assert_eq!(merged[1].key, b.key);
    }

    #[test]
    fn merge_alts_skips_duplicates_inside_the_batch() {
        let a = mk_alt(1);
        let (merged, added) = merge_alts(&[], [a.clone(), a.clone(), a.clone()]);
        assert_eq!(added, 1);
        assert_eq!(merged.len(), 1);
    }

    #[test]
    fn add_alt_reports_added_and_ignores_dupes() {
        let mut ctx = SendContext::new(
            Arc::new(Keypair::new()),
            HashParam::Blockhash(Hash::new_unique()),
            Arc::new(vec![mk_alt(1)]),
        );
        let dup = ctx.alt[0].clone();
        let fresh = mk_alt(2);
        assert_eq!(ctx.add_alt([dup, fresh.clone()]), 1, "只有 fresh 是新增");
        assert_eq!(ctx.alt.len(), 2);
        assert_eq!(ctx.add_alt([fresh]), 0, "再来一次全是重复");
        assert_eq!(ctx.alt.len(), 2);
    }

    #[test]
    fn with_alts_is_chainable() {
        let a = mk_alt(1);
        let ctx = SendContext::new(
            Arc::new(Keypair::new()),
            HashParam::Blockhash(Hash::new_unique()),
            Arc::new(vec![]),
        )
        .with_alts([a.clone(), a.clone()]);
        assert_eq!(ctx.alt.len(), 1, "批内重复也要去重");
        assert_eq!(ctx.alt[0].key, a.key);
    }
}
