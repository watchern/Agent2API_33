//! 手动、批量与自动余额查询共用按账号隔离的任务。每条完成后立即落库；
//! 配置变化、取消和替换使旧任务失效，结果提交与限制器判定使用同一份有效配置。
//! 单次上游超时之外，整轮查询还有独立的总时限，重试不能越过该时限。

// 上游把本文件按职责拆成子模块（query / recovery / queue / network /
// diagnostics），自己不再直接用 `std::time::Duration`（改成全路径写法）。
// 我们 fork 侧新增的「余额快照缓存」仍然要用这几个标准库类型，
// 所以这一组导入保留 ours。
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::server::core::account_store::AccountStore;
use crate::server::core::limiter;
use crate::server::core::usage_records;

use crate::server::logging;

pub(crate) mod config;
pub(crate) mod diagnostics;
pub mod jobs;
pub(crate) mod network;
mod query;
mod recovery;
mod queue;
mod run;
pub(crate) mod schedule;

pub(crate) use schedule::note_account_activity;

use query::UsageFailure;

pub(crate) fn current_query_deadline() -> Option<tokio::time::Instant> {
    QUERY_DEADLINE.try_with(|deadline| *deadline).ok().flatten()
}

tokio::task_local! {
    static QUERY_ACCOUNT: Option<(String, String)>;
    static QUERY_DEADLINE: Option<tokio::time::Instant>;
    static QUERY_CANCEL: Option<tokio_util::sync::CancellationToken>;
}

pub(crate) async fn scope_query_deadline<F: std::future::Future>(deadline: Option<tokio::time::Instant>, work: F) -> F::Output {
    QUERY_DEADLINE.scope(deadline, work).await
}

pub(crate) fn account_query_deadline(provider: &str, account: &str) -> Option<tokio::time::Instant> {
    is_account_query(provider, account).then(|| QUERY_DEADLINE.try_with(|deadline| *deadline).ok().flatten()).flatten()
}

pub(crate) async fn scope_query_cancel<F: std::future::Future>(
    cancel: Option<tokio_util::sync::CancellationToken>,
    work: F,
) -> F::Output {
    QUERY_CANCEL.scope(cancel, work).await
}

pub(crate) fn account_query_cancel(provider: &str, account: &str) -> Option<tokio_util::sync::CancellationToken> {
    is_account_query(provider, account)
        .then(|| QUERY_CANCEL.try_with(Clone::clone).ok().flatten())
        .flatten()
}

pub(crate) async fn scope_account_query<F: std::future::Future>(
    provider: &str,
    account: &str,
    active: bool,
    work: F,
) -> F::Output {
    QUERY_ACCOUNT.scope(active.then(|| (provider.to_string(), account.to_string())), work).await
}

pub(crate) fn is_account_query(provider: &str, account: &str) -> bool {
    !provider.is_empty() && !account.is_empty() && QUERY_ACCOUNT.try_with(|current| {
        current.as_ref().is_some_and(|(owner, id)| owner == provider && id == account)
    }).unwrap_or(false)
}

/// 目标集合解析失败。
///
/// core 不认识 axum，因此这里带 `message` / `status_code` 两个字段，由 api 层
/// 转成管理信封的响应 —— 而不是在 core 里造一个 `Response`。
#[derive(Clone, Debug)]
pub struct TargetError {
    pub message: String,
    pub status_code: u16,
}

/// 批量操作的目标集合：**全部可用账号**（`available: false` 的除外），外加
/// 被跳过的数量。
///
/// `provider`：`Some(id)` 只取该家；`None` 跨四家取（**余额查询**用它 ——
/// 四家的余额接口各不相同、由各自适配器负责）。显式指定 id 时**不做过滤**
/// （与「显式指定就执行」的既有语义一致）。
///
/// ── 为什么不再按 `enabled` 过滤 ─────────────────────────────
/// 禁用只表示「不参与转发」，与「这个账号还剩多少」无关 —— 与单查路径
/// （`?id=`）的既有口径一致。按启用状态把批量 / 定时这一轮挡掉，界面上那些
/// 行就永远是「未查询」，用户只能逐个手点「余额」按钮才看得到读数：定时查询
/// 等于白跑（真实反馈：账号大多处于禁用状态时，余额列看起来像从没查过）。
///
/// 从 `api::accounts` 下沉（原 `resolve_batch_targets`）：它是纯粹的数据判定，
/// 不含任何 HTTP 语义，而「定时查询积分」必须与手动查询用**同一份口径**
/// —— 两条路径各写一份，「跳过了几个账号」这种算法迟早会漂。
///
/// 返回 `(targets, skipped)`：`skipped` 是「范围内**不可用**
/// （`available: false`）的数量」—— 那些账号连凭证都不完整，查询只会稳定
/// 失败，所以不进目标集合（与「已知必然失败就别发请求」同一取舍）。
pub fn resolve_batch_targets(
    store: &AccountStore,
    provider: Option<&str>,
    id: Option<&str>,
) -> Result<(Vec<Value>, usize), TargetError> {
    // 本函数只读 accounts 数组；旧入口会顺手算 provider 摘要与排序（稳态
    // 约 1.3 秒），那是余额查询热路径上的纯浪费。
    let snapshot = store.account_rows();
    let accounts: Vec<Value> = snapshot
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // provider 缺失的账号按默认 provider 归属（与 store 的兜底口径一致：
    // 旧记录没有这个字段），否则它们会在两种过滤下都被漏掉
    let in_scope = |account: &Value| match provider {
        None => true,
        Some(provider) => {
            account
                .get("provider")
                .and_then(Value::as_str)
                .unwrap_or(crate::server::core::providers::DEFAULT_PROVIDER_ID)
                == provider
        }
    };
    let is_available = |account: &Value| {
        account.get("available").and_then(Value::as_bool).unwrap_or(true)
    };
    if let Some(id) = id.filter(|value| !value.is_empty()) {
        let found: Vec<Value> = accounts
            .iter()
            .filter(|account| account.get("id").and_then(Value::as_str) == Some(id))
            .cloned()
            .collect();
        if found.is_empty() {
            return Err(TargetError { message: "账号不存在".to_string(), status_code: 404 });
        }
        return Ok((found, 0));
    }
    // 目标集合 = 范围内全部**可用**账号（不看 enabled，见函数头）；
    // skipped 记的是范围内不可用的数量，供界面说清「为什么少了几行」
    let (mut targets, mut skipped) = (Vec::new(), 0usize);
    for account in accounts.into_iter().filter(in_scope) {
        if is_available(&account) {
            targets.push(account);
        } else {
            skipped += 1;
        }
    }
    Ok((targets, skipped))
}

pub(crate) fn is_verification_required(code: Option<&str>) -> bool {
    matches!(
        code,
        Some("usage_verification_required" | "antigravity_verification_required" | "antigravity_account_action")
    )
}

pub(crate) fn is_usage_notice_code(code: Option<&str>) -> bool {
    matches!(
        code,
        Some(
            "usage_not_configured"
                | "usage_unavailable"
                | "account_origin_authorization_required"
                | "account_origin_proxy_unsupported"
                | "antigravity_eligibility"
                | "antigravity_scope_relogin"
        )
    )
}

fn no_usage_retry(code: Option<&str>) -> bool {
    recovery::requires_action(code)
        || is_verification_required(code)
        || is_usage_notice_code(code)
        || code.is_some_and(|code| {
            matches!(
                code,
                "account_proxy_unavailable"
                    | "refresh_token_expired"
                    | "credential_refresh_unavailable"
                    | "plugin_busy"
                    | "antigravity_service_restricted"
            ) || code.starts_with("cline_refresh_")
        })
}

/// 查询一个账号的余额 / 积分（**按账号所属 provider 分流到适配器**）。
///
/// ── 401：刷新后重试一次，但**只有能刷新的家才有这一步** ────────
/// 「401 说明 token 被服务端拒绝而非临期」——Node 版据此才走刷新重试，其它错误
/// 直接返回；四家的刷新协议各不相同，统一走 `refresh_access_token`（force 语义）。
///
/// 先问 `supports_refresh()` 是 **CatPaw 跳过重试的依据**：它上游没有刷新接口
/// （`X-Passport-Token` 过期只能在桌面端重新登录，见 `catpaw/adapter.rs`），对它
/// 的 401 做刷新重试会稳定失败，把一条「凭证过期」变成两条错误（刷新失败的信息
/// 盖住真正原因，用户反而看不出该做什么）。
///
/// 有刷新能力的家若刷新本身也失败，**两句都报**（原始 401 的原因 + 刷新失败的
/// 上游说明 + 「重新登录」这条出路），不再让刷新那句盖掉原始原因 —— 只给
/// `authorization_verify_error` 这种上游术语，用户看不出该做什么。
///
/// workbuddy 也走适配器：它的 `query_usage` 转调既有计费服务（结果形状不变）。
async fn query_usage_inner(
    store: &AccountStore,
    provider_id: &str,
    id: &str,
    refresh_available: &mut bool,
) -> Result<Value, UsageFailure> {
    // 自定义提供商（含「预置 API」卡片建的那些）走**余额方案**那条路：它们
    // 没有 `ProviderKind`（不在注册表里），只有提供商记录上的 `balanceScheme`
    // （七种方案见 `providers::custom::balance`）。这条分支必须在下面那句
    // 「未知的提供商」之前 —— 否则自定义账号会稳定撞上它。
    if crate::server::core::custom_providers::is_custom_provider_id(provider_id) {
        // 这家没有续期协议（四条链路都是静态凭证或账号密码），因此没有
        // 401 刷新重试那一步 —— 有的话反而会把「凭证不对」变成两条错误
        return crate::server::core::providers::custom::balance::query_usage(store, id)
            .await
            .map_err(|error| UsageFailure::Request(error.message, error.code, error.status_code));
    }
    // 注册表里没有的 id（前端比后端新、或手改过的账号文件）：明确报「未知的
    // 提供商」，不猜成任何一家（与全仓的 provider 口径一致）。
    //
    // ── 插件家在这里分流 ────────────────────────────────────────
    // 它们的 id 不在枚举里，但**在运行时注册表里** —— 用 `adapter_by_id`
    // 同时覆盖两类，而不是只认 `kind_from_id`（那会让插件家的余额查询
    // 报「未知的提供商」，而界面上明明有那张卡片）。
    let Some(adapter) = crate::server::core::providers::adapter::adapter_by_id(provider_id) else {
        return Err(UsageFailure::Request(
            format!("未知的提供商 {provider_id}，无法查询余额"),
            None,
            501,
        ));
    };
    match adapter.query_usage(store, id).await {
        Ok(usage) => Ok(usage),
        Err(error) => {
            // 不支持刷新的家直接返回原错误（CatPaw：重试必然失败，见上）
            if error.status_code != 401 || !adapter.supports_refresh() || store.needs_relogin(id) || !*refresh_available {
                return Err(UsageFailure::Request(error.message, error.code, error.status_code));
            }
            *refresh_available = false;
            if let Some(trace) = diagnostics::current() {
                trace.failed(&error.message, error.code.as_deref(), error.status_code);
            }
            if !diagnostics::retry_fits(std::time::Duration::ZERO) {
                return Err(UsageFailure::Request(error.message, error.code, error.status_code));
            }
            // 刷新走带核验的那条入口（与凭证自动维护同一判据）：适配器报 Ok
            // 只代表「这次调用没报错」，上游原样回旧值时凭据一个字节没动 ——
            // 不核验的话，刷新「成功」后的重试还是拿旧 token 撞同一面 401 墙，
            // 而记录上看不出刷新是假的（2026-11-07/08 AutoClaw 误报的同源问题）。
            if let Err(refresh_error) =
                crate::server::core::credential_maintenance::refresh_checked(store, adapter.as_ref(), id).await
            {
                // 刷新失败时**原始错误不能丢**：401 的两种含义（token 临期 /
                // 登录态已被上游作废）在界面上是两件不同的事，只留刷新接口那句
                // 上游术语（小浣熊是 `authorization_verify_error`）用户既看不懂、
                // 也不知道该做什么。两句都给出，并明确「重新登录」这条出路
                // ——这里能走到刷新，说明这家有续期能力，凭证失效的解法就是换一份。
                if recovery::requires_action(refresh_error.code.as_deref()) {
                    return Err(UsageFailure::Request(refresh_error.message, refresh_error.code, refresh_error.status_code));
                }
                return Err(UsageFailure::Request(
                    format!(
                        "{}；自动续期也失败：{}（登录态可能已被上游作废，请重新登录或重新导入该账号的凭证）",
                        error.message, refresh_error.message
                    ),
                    refresh_error.code.or(error.code),
                    refresh_error.status_code,
                ));
            }
            adapter
                .query_usage(store, id)
                .await
                .map_err(|retry| UsageFailure::Request(retry.message, retry.code, retry.status_code))
        }
    }
}

/// 这条账号是不是**访客形态**（公开形态上的 `isGuest`）。
///
/// 判据只读公开形态：插件账号由插件的 `account_view` 给，存量内置记录由
/// `store_view::public_account` 注入（见 `chatglm_accounts::guest_of_record`）。
/// 网关不解析凭证，所以这里不自己看 JWT。
fn is_guest(account: &Value) -> bool {
    account.get("isGuest").and_then(Value::as_bool) == Some(true)
}

/// 该账号所属 provider 是否声明了余额能力（`ProviderAdapter::supports_usage`），
/// **并且**这条账号本身有余额可查。
///
/// 为什么批量查询要过滤掉「不支持」的家：不支持的实现会给**每个账号**产出一行
/// 501 —— 用户看到一片红，而那不是故障、只是能力缺失（当前四家都支持，
/// 但注册表是可扩展的）。判据是各家的恒定能力声明，不是这次请求成不成功。
/// 未知 provider id 一并跳过；显式指定 id 的调用路径仍会走到那条明确报错。
///
/// 自定义提供商（含「预置 API」卡片建的那些）**不在注册表里**，能力来自提供商
/// 记录上的余额方案（`balanceScheme`，七种方案见 `providers::custom::balance`）：
/// 有方案 = 这一家有余额查询（凭证没配上时那次查询给「未配置」，不是不支持）。
///
/// ── 访客账号排除在这条判据之外（2026-10）─────────────────────
/// 智谱清言的访客没有积分体系（上游那几个接口对访客一律 401），查询的结果
/// **恒定为失败**，唯一的产物是余额列上一格红字。它不是「这次没查到」，而是
/// 「这条账号不存在可查的东西」—— 与「这家没有余额概念」是同一档事实，
/// 所以按账号形态一并排除：自动调度不再给它排期、批量查询不再把它算进分母。
/// 单账号路径（`?id=`）**不**过这条判据（见 `query_all`），用户手点那一行时
/// 仍会得到插件给的中性说明，而不是一个说不清理由的静默。
pub(crate) fn supports_usage(account: &Value) -> bool {
    if is_guest(account) {
        return false;
    }
    let provider_id = account
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or(crate::server::core::providers::DEFAULT_PROVIDER_ID);
    supports_usage_provider(provider_id)
}

pub(crate) fn supports_usage_provider(provider_id: &str) -> bool {
    if crate::server::core::custom_providers::is_custom_provider_id(provider_id) {
        return crate::server::core::providers::custom::balance::supports_usage(provider_id);
    }
    // 用 `adapter_by_id` 而不是 `kind_from_id`：插件家的 id 不在枚举里，
    // 但它们同样声明了 `supports_usage`（见上面那条注释）。
    crate::server::core::providers::adapter::adapter_by_id(provider_id)
        .map(|adapter| adapter.supports_usage())
        .unwrap_or(false)
}

pub fn refresh_configuration(store: &AccountStore) {
    jobs::reconcile(store);
    invalidate_snapshot();
}

/// 转发遇到上游明确报余额/积分不足时，触发一次带防抖（15 秒）的异步余额补查，
/// 尽快把真实余额读数拉平并与账号级余额暂停水位线对齐，避免阻塞当前转发链路。
pub(crate) fn refresh_after_balance_error(store: &AccountStore, account_id: &str) {
    if account_id.is_empty() {
        return;
    }
    const DEBOUNCE_MS: i64 = 15_000;
    let now = logging::now_ms();
    if now.saturating_sub(usage_records::load(account_id).last_attempt_at) < DEBOUNCE_MS {
        return;
    }
    let Some(account) = store.route_account(account_id) else {
        return;
    };
    if !supports_usage(&account)
        || account.get("needsRelogin").and_then(Value::as_bool) == Some(true)
        || recovery::waiting_for_change(store, account_id)
    {
        return;
    }
    let store = store.clone();
    crate::spawn_task(async move {
        let _ = run::start(&store, &account, false, false);
    });
}

pub fn start_queries(store: &AccountStore, id: Option<&str>, replace: bool) -> Result<Value, TargetError> {
    let single = id.filter(|value| !value.is_empty());
    let (targets, skipped) = resolve_batch_targets(store, None, single)?;
    let targets: Vec<_> = targets.iter().filter(|account| single.is_some() || supports_usage(account)).collect();
    let queries: Vec<Value> = targets.iter().filter_map(|account| run::start(store, account, replace, true).map(|job| job.state())).collect();
    if queries.len() != targets.len() {
        return Err(TargetError { message: "部分余额查询未能启动，请检查账号与数据库状态".to_string(), status_code: 503 });
    }
    Ok(json!({ "queries": queries, "skipped": skipped }))
}

pub fn start_queries_for_ids(store: &AccountStore, ids: &[String], replace: bool) -> Result<Value, TargetError> {
    let mut seen = std::collections::HashSet::new();
    let ordered: Vec<&str> = ids.iter().map(String::as_str).filter(|id| !id.is_empty() && seen.insert(*id)).collect();
    if ordered.is_empty() {
        return Ok(json!({ "queries": [], "skipped": 0 }));
    }
    let snapshot = store.list_accounts();
    let accounts: Vec<Value> = snapshot
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let by_id: std::collections::HashMap<&str, &Value> = accounts
        .iter()
        .filter_map(|account| account.get("id").and_then(Value::as_str).map(|id| (id, account)))
        .collect();
    let mut targets = Vec::new();
    let mut skipped = 0usize;
    for id in ordered {
        let Some(account) = by_id.get(id).copied() else {
            skipped += 1;
            continue;
        };
        let available = account.get("available").and_then(Value::as_bool).unwrap_or(true);
        if available && supports_usage(account) {
            targets.push(account);
        } else {
            skipped += 1;
        }
    }
    let queries: Vec<Value> = targets.iter().filter_map(|account| run::start(store, account, replace, true).map(|job| job.state())).collect();
    if queries.len() != targets.len() {
        return Err(TargetError { message: "部分余额查询未能启动，请检查账号与数据库状态".to_string(), status_code: 503 });
    }
    // 新任务刚登记，下一次 800ms 轮询必须立刻看到 running 状态，不能吃 1.5 秒缓存
    invalidate_snapshot();
    Ok(json!({ "queries": queries, "skipped": skipped }))
}

pub async fn query_all(store: &AccountStore, id: Option<&str>) -> Result<Value, TargetError> {
    let single = id.filter(|value| !value.is_empty());
    let (targets, skipped) = resolve_batch_targets(store, None, single)?;
    let queries: Vec<_> = targets.iter().filter(|account| single.is_some() || supports_usage(account))
        .filter_map(|account| run::start(store, account, false, true)).map(jobs::wait).collect();
    let results = futures::future::join_all(queries).await;
    invalidate_snapshot();
    Ok(json!({ "results": results, "skipped": skipped }))
}

// ─── Token 限制器的自动禁用钩子 ──────────────────────────────

/// 「Token 限额自动禁用」钩子：sweeper 每轮（10 秒）在窗口事实刷新后判定。
///
/// 命中条件（三条全要）：
///   1. 账号启用中（幂等：已禁用的账号不再执行、不再重复打日志）；
///   2. 配了启用的 Token **disable** 规则（skip 档不归它管 —— 选路过滤在拦）；
///   3. 当前窗口消耗 ≥ 阈值（事实表由上一行 `refresh_token_facts` 刚刷新过，
///      请求收尾还有增量记账兜着，读数最多旧 10 秒 —— 对硬动作足够）。
///
/// 禁用走 `update_account` 既有写路径（与手动禁用同一入口，「已禁用」的变更
/// 日志照常出现），再补一条说明原因的日志。**不自动恢复**：窗口重置也保持
/// 禁用，需手动启用 —— 与余额禁用档同一语义（原型评审定的口径）。
fn enforce_token_disable(store: &AccountStore, accounts: &[Value], now: i64) {
    let facts = limiter::token_facts();
    for account in accounts {
        if account.get("limiterGroups").is_some() { continue; }
        if matches!(account.get("enabled"), Some(Value::Bool(false))) {
            continue;
        }
        let Some(id) = account.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some((rule, used)) = limiter::token_disable_hit(account, &facts, now) else {
            continue;
        };
        let display = account
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(id);
        match store.update_account(id, &json!({ "enabled": false })) {
            Ok(_) => logging::log_with_level(
                "[Usage]",
                &format!(
                    "账号「{display}」{}消耗 {} Token 达到上限 {}，已自动禁用（重置也不恢复，请手动启用）",
                    if rule.reset == limiter::LimiterReset::Daily {
                        "今日".to_string()
                    } else {
                        format!("{}内", limiter::describe_period(rule.period))
                    },
                    used,
                    rule.threshold,
                ),
                "warn",
            ),
            Err(error) => logging::verbose(
                "[Usage]",
                &format!("账号 {id} Token 限额自动禁用失败：{}", error.message),
            ),
        }
    }
}

// ─── 每账号自动查询的心跳调度 ────────────────────────────────

/// 心跳判定间隔：10 秒（与 `scheduled_tasks` 的 tick 同一量级）。
/// 账号间隔下限是 30 秒，这个粒度意味着「到点后最多晚 10 秒查询」——
/// 用户感知不到，空转代价只是每 10 秒一次读库（到期判定全部在内存与
/// 记录表的小查询里）。
pub const SWEEP_TICK_MS: u64 = 10_000;

/// 相邻两次自动查询的**全局间隔**：10 分钟（2026-11-11 用户指定的节奏）。
///
/// 自动轮询是**串行**的：查完一个账号，至少隔这么久才轮到下一个 ——
/// 余额读数本来就是分钟级的数据，逐个查与并发查信息量相同，但上游从
/// 「N 个账号每分钟齐发一轮」变成「每 10 分钟一个请求」。账号多时每个
/// 账号的读数按 N×10 分钟轮转更新；单账号时它每 10 分钟刷新一次。
/// 手动查询（工具栏按钮 / 单行按钮）不受这道闸：那是用户显式发起的。
pub const SWEEP_GAP_MS: u64 = 10 * 60 * 1000;

/// 上一次自动查询的启动时刻（毫秒；0 = 进程启动后还没轮询过）。
/// 全局只有 sweeper 一个写者，读写在 AtomicI64 上完成，无需持锁。
static LAST_SWEEP_START: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// 起动每账号自动查询的心跳循环（`ServerState::bootstrap` 调一次，进程内
/// 只有这一个循环）。循环体：扫到期账号 → 按 [`SWEEP_GAP_MS`] 的节奏**逐个**
/// 启动 → 落记录 → 钩子。
pub fn spawn_sweeper(store: AccountStore) {
    crate::spawn_task(async move {
        loop {
            sweep_due(&store).await;
            tokio::time::sleep(std::time::Duration::from_millis(SWEEP_TICK_MS)).await;
        }
    });
}

/// 一轮清扫：从「配置了自动查询且到期」的账号里挑**一个**启动。
///
/// 到期判定（`usage_records::query_interval_of` + 记录的 `last_attempt_at`）
/// 是「记录 + 配置」的纯函数，见模块头 —— 这里没有任何内存排期可丢。
/// 批量查询排除 `supports_usage == false` 的家（避免一整片 501，与手动批量
/// 同口径）；没凭证的账号**不排除**：那是本地就能给出的失败结论，写进记录
/// 让界面如实显示「没有可用凭证」，与手动批量同一行为。
///
/// ── 串行节奏（2026-11-11 改造）────────────────────────────────
/// 每轮最多启动**一个**账号，且两次启动之间至少隔 [`SWEEP_GAP_MS`]：
/// 挑 `last_attempt_at` 最旧的那个（最久没查过的最优先），其余到期账号
/// 留给后面的轮次。旧实现是「到期的全部并发启动」—— 默认间隔 60 秒时
/// N 个账号每分钟同时打一轮上游，风控与日志都吃不消。
///
/// ── Token 限制器的两件事也在这一轮做（先于「没有到期账号」的早退）──
///   ① **全量刷新窗口事实**（`limiter::refresh_token_facts`）：按启用中的全部
///      Token 周期把当前窗口的每账号消耗重算一遍 —— 窗口翻页后的旧读数由此
///      归零，新配的规则由此进表；10 秒一轮，走 schema v9 的聚合索引。
///   ② **Token 自动禁用判定**（`enforce_token_disable`）：disable 档命中
///      （当前窗口消耗 ≥ 阈值）就把账号禁用 —— 与余额禁用同一条硬动作语义。
async fn sweep_due(store: &AccountStore) {
    // 剖析插桩（2026-11-12）：tick 每 10 秒一次，此前日志表聚合占 6-10 秒时
    // 每条触库操作都排队。日志统计已修（索引+TTL），本插桩看 tick 自身剩余
    // 占用：prune_orphans 的 DELETE NOT IN、逐账号记录读、due 计算。
    let tick_started = std::time::Instant::now();
    usage_records::prune_orphans();
    let prune_at = tick_started.elapsed();
    let now = logging::now_ms();
    // 全量账号快照（不看启用 / 可用）：Token 事实表要覆盖所有配了规则的账号，
    // 包括禁用的 —— 用户重新启用时读数已经在，不用等下一轮刷新才生效
    let all_accounts: Vec<Value> = store
        .account_rows()
        .get("accounts")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    limiter::refresh(&all_accounts);
    limiter::enforce_disable(store, &all_accounts);
    let limiter_at = tick_started.elapsed();
    let kinds = limiter::enabled_token_kinds(&all_accounts);
    // Token 窗口事实的全量聚合要走 requests 大表（索引 GROUP BY，本机单轮
    // 秒级），每 10 秒一轮会把唯一的 DB 连接反复占成秒级窗口 —— 任何触库
    // 请求（含 /api/session 的阶段日志写）都在它后面排队。窗口读数本来就是
    // 分钟级数据：降到 60 秒一轮，读数粒度无感知差异。
    if !kinds.is_empty() {
        static LAST_TOKEN_FACTS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
        let last_facts = LAST_TOKEN_FACTS.load(std::sync::atomic::Ordering::Relaxed);
        if now.saturating_sub(last_facts) >= 60_000 {
            LAST_TOKEN_FACTS.store(now, std::sync::atomic::Ordering::Relaxed);
            limiter::refresh_token_facts(&kinds);
            enforce_token_disable(store, &all_accounts, now);
        }
    }
    // 距上次自动查询不足一个间隔：这一轮只做 Token 记账，不发起查询
    // （用户指定的 10 分钟串行节奏；上游新增的 select_due 负责挑谁到期，
    //  这里的全局闸门继续保证一轮最多启动一个，避免 N 个账号齐打上游）。
    let last = LAST_SWEEP_START.load(std::sync::atomic::Ordering::Relaxed);
    if last > 0 && now.saturating_sub(last) < SWEEP_GAP_MS as i64 {
        return;
    }
    let records = usage_records::cached_snapshot();
    let candidates: Vec<(Value, i64, i64)> = match resolve_batch_targets(store, None, None) {
        Ok((targets, _skipped)) => targets,
        Err(_) => return, // 目标集合解析失败（库不可用等）：这一轮什么都不做
    }
    .into_iter()
    .filter(supports_usage)
    .filter(|account| !crate::server::core::plugin_host::operations::active_for_provider(
        account.get("provider").and_then(Value::as_str).unwrap_or("")))
    .filter(|account| account.get("needsRelogin").and_then(Value::as_bool) != Some(true))
    .filter_map(|account| {
        let interval = usage_records::query_interval_of(&account)?;
        let id = account.get("id").and_then(Value::as_str)?;
        if recovery::waiting_for_change(store, id) { return None; }
        let last_attempt_at = records.get(id).map(|record| record.last_attempt_at).unwrap_or(0);
        Some((account, interval, last_attempt_at))
    })
    .collect();
    let due = schedule::select_due(candidates, now);
    if due.is_empty() {
        return;
    }
    // 上游的 select_due 已按「刚调用过优先 / 最久未刷顺序」与同出口错峰挑好队形，
    // fork 的串行节奏在这里取队首一个，其余留给下一个 10 分钟窗口。
    if tick_started.elapsed().as_millis() > 500 {
        crate::server::logging::console(
            "[Usage]",
            &format!(
                "余额巡检 tick {} ms（清理 {} / 限制器 {} / 到期计算 {} ms，到期 {} 个）",
                tick_started.elapsed().as_millis(),
                prune_at.as_millis(),
                limiter_at.saturating_sub(prune_at).as_millis(),
                tick_started.elapsed().saturating_sub(limiter_at).as_millis(),
                due.len(),
            ),
        );
    }
    let account = &due[0];
    LAST_SWEEP_START.store(now, std::sync::atomic::Ordering::Relaxed);
    run::start(store, account, false, false);
}

// ─── 快照（前端 20 秒轮询的读点）─────────────────────────────

/// 各账号最近一次的查询结论（**出口已做两类过滤**）。从未查过时给
/// `{at: 0, results: [], skipped: 0}` —— 界面据此显示「还没有查询结果」，
/// 而不是把空数组当成「一个账号都没有」。
///
/// 形状与手动查询响应兼容（前端 `applyBalances` 同一份解析），每行的 `at`
/// 表示本次尝试时刻，`lastSuccessAt` 表示最近成功时刻。失败保持 `usage: null`，
/// 历史成功读数另放在 `lastUsage`，不能因历史读数存在就抹掉本次错误。
///
/// ── Token 限制器读数（`tokenAt` / `tokenUsage`）──────────────
/// 余额读数只在查询到期时变化，`at` 不动就说明整份快照没新东西；Token 周期
/// 消耗随每条请求变化，所以另带自己的时刻 `tokenAt`（恒为本次计算时刻，前端
/// 按它判断要不要应用），与余额的 `at` 各走各的。`tokenUsage` 按账号给启用中
/// 的每个 Token 周期一项 `{period, windowStart, used}`（内存事实表投影，零
/// SQL；事实由心跳 10 秒刷新 + 请求收尾增量记账兜着）。
///
/// 出口不返回已删除账号和访客账号的行。
/// 修改代理、凭证或账号资料不代表余额查询成功，失败记录不能因此隐藏；
/// 只有后续成功的余额查询才能清除失败状态，历史读数和成功时间保持原样。
///
/// 访客没有积分体系（见 `supports_usage` 的说明），其历史失败记录也不返回。
pub fn snapshot(store: &AccountStore) -> Value {
    snapshot_with_rev(store, None)
}

/// 上游 `resultsRev` 与 fork 快照缓存的合并口径：
/// 缓存里**永远存完整结果**（不带 expected rev 的那一版），命中后按调用方给的
/// rev 现场裁掉 `results`。这样既保留 1.5 秒单飞缓存（并发请求不再抢唯一 DB
/// 连接），也不会因为「第一个调用方带了 rev」把后续调用方的结果一起裁掉。
pub fn snapshot_with_rev(store: &AccountStore, expected_results_rev: Option<&str>) -> Value {
    let epoch = SNAPSHOT_EPOCH.load(Ordering::Relaxed);
    let mut cache = snapshot_cache().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let value = match cache.as_ref() {
        Some((at, cached_epoch, cached)) if at.elapsed() < SNAPSHOT_TTL && *cached_epoch == epoch => cached.clone(),
        _ => {
            let built = build_snapshot(store);
            *cache = Some((Instant::now(), epoch, built.clone()));
            built
        }
    };
    drop(cache);
    let expected = expected_results_rev.map(str::trim).filter(|value| !value.is_empty());
    if let Some(expected) = expected {
        if value.get("resultsRev").and_then(Value::as_str) == Some(expected) {
            let mut trimmed = value;
            if let Some(object) = trimmed.as_object_mut() {
                object.remove("results");
                object.insert("resultsUnchanged".to_string(), Value::Bool(true));
            }
            return trimmed;
        }
    }
    value
}

fn build_snapshot(store: &AccountStore) -> Value {
    // 剖析插桩：五段计时把墙钟钉到具体调用；排序写在 json! 之前，
    // 否则那段耗时落进「总计 - 限制器」的差额，日志看起来对不上总耗时。
    let started = Instant::now();
    let queries = jobs::states(store);
    let jobs_at = started.elapsed();
    let records = usage_records::cached_snapshot();
    let records_at = started.elapsed();
    let cached = store.routing_snapshot();
    let accounts_at = started.elapsed();
    let mut sorted_accounts: Vec<Value> = cached.public_accounts.iter().map(|a| a.as_ref().clone()).collect();
    sorted_accounts.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    let results_rev = crate::server::api::accounts_usage_snapshot::results_revision(&sorted_accounts, &records);
    let mut rows = Vec::new();
    let mut at = 0i64;
    for (id, record) in records.iter() {
        let Some(account) = cached.public_by_id.get(id.as_str()) else { continue };
        if is_guest(account) {
            continue;
        }
        at = at.max(record.last_attempt_at);
        let name = account.get("name").cloned().unwrap_or(Value::Null);
        if let Some(error) = record.error.as_deref() {
            let last_usage = record.usage.as_ref().map(usage_records::compact_for_snapshot);
            rows.push(json!({
                "id": id,
                "name": name,
                "usage": Value::Null,
                "error": error,
                "code": record.code,
                "diagnostics": record.diagnostics,
                "at": record.last_attempt_at,
                "lastUsage": last_usage,
                "lastSuccessAt": record.last_success_at,
                "requestId": record.query_request_id,
                "stale": !record.query_config.is_empty() && account.get("usageConfigKey").and_then(Value::as_str) != Some(record.query_config.as_str()),
            }));
        } else if let Some(usage) = record.usage.as_ref() {
            rows.push(json!({
                "id": id,
                "name": name,
                "usage": usage_records::compact_for_snapshot(usage),
                "error": Value::Null,
                "at": record.last_attempt_at,
                "lastSuccessAt": record.last_success_at,
                "requestId": record.query_request_id,
                "stale": !record.query_config.is_empty() && account.get("usageConfigKey").and_then(Value::as_str) != Some(record.query_config.as_str()),
            }));
        }
    }
    // Token 限制器读数：按账号投影内存事实表（没有配 Token 规则的账号不出现，
    // 前端按「没配规则」处理）。前端 20 秒轮询这份快照，读数的时效上限即轮询间隔。
    // 全量事实重算（counter::refresh）只在 sweeper 里按 60 秒节流跑，读路径
    // 一律投影内存事实表 —— 旧实现每次快照全量扫 account_limiter_events，
    // 在单连接互斥下把只读接口变成整网关的写锁持有者。
    let now = logging::now_ms();
    let facts = limiter::token_facts();
    let mut token_usage = serde_json::Map::new();
    for account in &cached.public_accounts {
        let entries = limiter::token_usage_rows(account, &facts, now);
        if entries.is_empty() {
            continue;
        }
        if let Some(id) = account.get("id").and_then(Value::as_str) {
            token_usage.insert(id.to_string(), Value::Array(entries));
        }
    }
    let source_facts = limiter::sources::facts();
    let counts = limiter::counter::facts();
    let mut limiter_states = serde_json::Map::new();
    let mut quota_sources = serde_json::Map::new();
    let mut limiter_models = serde_json::Map::new();
    for account in &cached.public_accounts {
        let Some(id) = account.get("id").and_then(Value::as_str) else { continue };
        let provider = crate::server::core::routing::provider_of(account);
        quota_sources.insert(id.to_string(), limiter::sources::rows_for(account, &source_facts));
        limiter_states.insert(id.to_string(), limiter::types::json_of(&limiter::evaluate::states(account, &source_facts, &counts, now)));
        limiter_models.entry(provider.to_string()).or_insert_with(|| Value::Array(limiter::sources::account_models(provider)));
    }
    let visible_accounts: Vec<Value> = cached.public_accounts.iter()
        .filter(|account| crate::server::core::account_store::store_view::account_visible(
            crate::server::core::routing::provider_of(account),
        ))
        .map(|account| account.as_ref().clone())
        .collect();
    let visible_at = started.elapsed();
    let sorting = crate::server::core::account_order::sorting(&visible_accounts, now);
    let sorted_at = started.elapsed();
    let mut payload = json!({
        "at": at,
        "queries": queries,
        "skipped": 0,
        "tokenAt": now,
        "tokenUsage": token_usage,
        "dailyBurn": crate::server::core::daily_credit_burn::snapshot_all(now),
        "dailyBurnRev": crate::server::core::daily_credit_burn::revision(),
        "limiterStates": limiter_states,
        "quotaSources": quota_sources,
        "limiterModels": limiter_models,
        "sorting": sorting,
        "resultsRev": results_rev,
        "results": Value::Array(rows),
    });
    let total = started.elapsed();
    if total.as_millis() > 500 {
        crate::server::logging::console(
            "[Usage]",
            &format!(
                "余额快照 {} ms（任务状态 {} / 记录表 {} / 账号 {} / 限制器 {} / 排序 {} ms）",
                total.as_millis(),
                jobs_at.as_millis(),
                records_at.saturating_sub(jobs_at).as_millis(),
                accounts_at.saturating_sub(records_at).as_millis(),
                visible_at.saturating_sub(accounts_at).as_millis(),
                sorted_at.saturating_sub(visible_at).as_millis(),
            ),
        );
    }
    payload
}

// ─── 快照结果缓存（2026-11-13） ───────────────────────────────
//
// 账号页同时有三条读：20 秒一轮的常规刷新、余额任务进行中每 800ms 一轮的
// 状态轮询、以及签到/领取成功后的立即补查。旧实现每次请求都从头构造整份
// 快照（账号公开形态 → 限制器投影 → 排序），其中 counter::refresh 每轮还要
// 全量重扫 account_limiter_events。所有触库操作共用唯一一把 DB 连接锁，
// 这些请求因此互相排队：trace 实测单条 6–14 秒，并把 /api/session、日志
// 统计、健康检查一起堵在后面 —— 「账号中心刷新卡死」就是这个队列；前端读
// 快照只有 5 秒时限，于是余额读数每次都被丢弃，界面自然一直显示不出来。
//
// TTL 1.5 秒只挡重复计算：覆盖 800ms 轮询的相邻两轮，账号变更与余额结果
// 最多 1.5 秒后可见；任务状态变化（开始/完成/取消）显式调 invalidate_snapshot，
// 用户点「查询余额」后下一轮立即拿到新结果。整份构造放在 Mutex 内完成，
// 天然单飞：并发请求只有第一个在算，其余等它写回后直接取缓存，不会一起
// 抢 DB 锁。持锁的是 blocking 线程（见 api::accounts_usage），不占 tokio worker。

/// 快照结果的缓存时限。
const SNAPSHOT_TTL: Duration = Duration::from_millis(1500);

/// 缓存版本号：任务状态一变就 +1，迫使下一次快照重算。
///
/// 用原子而不是「加锁清空缓存」是为了避开锁顺序反转：build_snapshot 持缓存锁
/// 时会调 jobs::states 取任务注册表锁，若失效方反过来持注册表锁再抢缓存锁，
/// 两边就会互等。原子加法不拿任何锁，从根上消除这条死锁路径。
static SNAPSHOT_EPOCH: AtomicU64 = AtomicU64::new(0);

fn snapshot_cache() -> &'static Mutex<Option<(Instant, u64, Value)>> {
    static CACHE: OnceLock<Mutex<Option<(Instant, u64, Value)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

/// 让下一次快照立即重算（余额任务开始 / 结束 / 取消时调用）。
pub(crate) fn invalidate_snapshot() {
    SNAPSHOT_EPOCH.fetch_add(1, Ordering::Relaxed);
}

