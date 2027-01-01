use super::*;

fn version(conn: &Connection) -> i64 {
    conn.pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

fn table_names(conn: &Connection) -> Vec<String> {
    conn.prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn every_supported_schema_version_can_upgrade_without_losing_accounts() {
    for old in 1..=SCHEMA_VERSION {
        let conn = Connection::open_in_memory().unwrap();
        let mut cleaned = 0;
        for version in 1..=old {
            apply_version(&conn, version, &mut cleaned).unwrap();
        }
        conn.pragma_update(None, "user_version", old).unwrap();
        let data = r#"{"id":"kept","accessToken":"secret","future":{"keep":true}}"#;
        conn.execute(
            "INSERT INTO accounts(id,provider,priority,enabled,added_at,data) VALUES ('kept','workbuddy',7,1,0,?1)",
            [data],
        ).unwrap();
        migrate(&conn).unwrap();
        assert_eq!(version(&conn), SCHEMA_VERSION, "from={old}");
        let stored: String = conn
            .query_row("SELECT data FROM accounts WHERE id='kept'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(stored, data, "from={old}");
        let tables = table_names(&conn);
        migrate(&conn).unwrap();
        assert_eq!(table_names(&conn), tables, "二次升级应为空操作：from={old}");
    }
}

#[test]
fn newer_database_is_rejected_before_any_schema_or_data_change() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE future_data(value TEXT); INSERT INTO future_data VALUES ('keep');",
    )
    .unwrap();
    conn.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    let before = table_names(&conn);
    assert!(migrate(&conn).is_err());
    assert_eq!(version(&conn), SCHEMA_VERSION + 1);
    assert_eq!(table_names(&conn), before);
    assert_eq!(
        conn.query_row("SELECT value FROM future_data", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "keep"
    );
}

#[test]
fn migration_failure_does_not_advance_the_version_and_can_be_retried() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(V1_SCHEMA).unwrap();
    conn.pragma_update(None, "user_version", 1).unwrap();
    conn.execute_batch("ALTER TABLE requests RENAME TO held_requests;")
        .unwrap();
    assert!(migrate(&conn).is_err());
    assert_eq!(version(&conn), 1);
    assert!(conn.is_autocommit());
    conn.execute_batch("ALTER TABLE held_requests RENAME TO requests;")
        .unwrap();
    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);
}

#[test]
fn v39_summary_index_upgrade_covers_report_queries_and_preserves_results() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=39 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 39).unwrap();
    conn.execute_batch(
        "INSERT INTO requests (ts, model, upstream_model, status, error, is_test, origin,
                               total_tokens, cache_read_tokens, prompt_tokens, completion_tokens)
         VALUES (100, 'test', 'wire', 200, NULL, 1, 'gateway', 10, 2, 7, 3),
                (200, 'running', 'wire', 0, NULL, 0, 'gateway', 10, 2, 7, 3),
                (300, 'ok', 'wire', 200, NULL, 0, 'gateway', 10, 2, 7, 3),
                (400, 'failed', 'wire', 500, NULL, 0, 'gateway', 10, 2, 6, 4),
                (500, 'interrupted', 'wire', 200, '', 0, 'gateway', 10, 2, 5, 5),
                (600, 'local', 'wire', 201, NULL, 0, 'local_direct', 10, 2, 4, 6),
                (99, 'old', 'wire', 200, NULL, 0, 'gateway', 10, 2, 7, 3),
                (901, 'future', 'wire', 200, NULL, 0, 'gateway', 10, 2, 7, 3);",
    )
    .unwrap();

    // Keep the projection and predicates aligned with cache_report::select_summary_rows.
    let summary_sql = "SELECT ts, model, upstream_model, total_tokens, cache_read_tokens, \
                       prompt_tokens, completion_tokens, \
                       (status >= 200 AND status < 300 AND error IS NULL) \
                       FROM requests WHERE ts >= 100 AND ts <= 900 \
                       AND is_test = 0 AND status <> 0";
    let select = |sql: &str| {
        let mut rows = conn
            .prepare(sql)
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, bool>(7)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows.sort_unstable();
        rows
    };
    let before = select(summary_sql);
    assert_eq!(
        before,
        [(300, 3, true), (400, 4, false), (500, 5, false), (600, 6, true)]
    );

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);
    // 上游 v3.6.9 的报表查询统一带 `stats_cleared = 0`（请求清理标志列），
    // 覆盖索引把它放进联合前缀，查询必须同样命中。
    let summary_sql_after = format!("{summary_sql} AND stats_cleared = 0");
    assert_eq!(select(&summary_sql_after), before);
    for (origin_clause, expected, expected_cache) in [
        ("", before.clone(), (8, 22)),
        (" AND origin = 'gateway'", before[..3].to_vec(), (6, 18)),
        (" AND origin = 'local_direct'", before[3..].to_vec(), (2, 4)),
    ] {
        let sql = format!("{summary_sql_after}{origin_clause}");
        assert_eq!(select(&sql), expected);
        // The cache-window aggregate also runs under the shared database lock.
        let cache_sql = format!(
            "SELECT COALESCE(SUM(CASE WHEN ts >= 300 THEN cache_read_tokens END), 0), \
             COALESCE(SUM(CASE WHEN ts >= 300 THEN prompt_tokens END), 0) \
             FROM requests WHERE ts >= 100 AND ts <= 900 AND is_test = 0 AND stats_cleared = 0{origin_clause}"
        );
        let cache: (i64, i64) = conn
            .query_row(&cache_sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap();
        assert_eq!(cache, expected_cache);
        // 上游 v3.6.7 的 v48 把速度列也纳入覆盖索引，报表折线查询必须同样命中。
        let speed_summary_sql = format!(
            "SELECT ts, model, upstream_model, total_tokens, cache_read_tokens, \
             prompt_tokens, completion_tokens, \
             (status >= 200 AND status < 300 AND error IS NULL), \
             origin, is_stream, decode_tokens, decode_ms, decode_status, duration_ms, first_response_ms \
             FROM requests WHERE ts >= 100 AND ts <= 900 \
             AND is_test = 0 AND status <> 0 AND stats_cleared = 0{origin_clause}"
        );
        for query in [&sql, &speed_summary_sql, &cache_sql] {
            let plan: Vec<String> = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
                .unwrap()
                .query_map([], |row| row.get(3))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                plan.iter()
                    .any(|step| step.contains("USING COVERING INDEX idx_requests_summary")),
                "query={query}, plan={plan:?}"
            );
        }
    }
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM requests", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 8);
}

#[test]
fn v36_migrates_local_direct_antigravity_requests_and_daily_provider_stats() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=35 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 35).unwrap();

    conn.execute(
        "INSERT INTO requests (id, ts, model, account_id, account_name, status, provider, client, origin) \
         VALUES ('req-ld-1', 1760000000000, 'gemini-4-neon', 'local-direct', '本机直连', 200, 'local-direct', 'Antigravity', 'local_direct')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO local_direct_refs (request_id, agent_id, root_kind, source_key, ts) \
         VALUES ('req-ld-1', 'antigravity', 'desktop', 'k-1', 1760000000000)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO requests (id, ts, model, account_id, account_name, status, provider, client, origin) \
         VALUES ('req-ld-2', 1760000001000, 'gemini-4-neon', 'local-direct:antigravity:custom@example.com', '我的号', 200, 'local-direct', 'Antigravity', 'local_direct')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO local_direct_refs (request_id, agent_id, root_kind, source_key, ts) \
         VALUES ('req-ld-2', 'antigravity', 'cli', 'k-2', 1760000001000)",
        [],
    )
    .unwrap();

    let daily_stats = serde_json::json!([
        {"provider": "antigravity", "requests": 2, "successful": 2, "tokens": 100, "costUsd": 0.1, "unpricedRequests": 0},
        {"provider": "local-direct", "requests": 3, "successful": 3, "tokens": 250, "costUsd": 0.25, "unpricedRequests": 1}
    ])
    .to_string();
    conn.execute(
        "INSERT INTO request_daily (date, requests, successful, tokens, provider_stats) \
         VALUES ('2026-11-26', 5, 5, 350, ?1)",
        [daily_stats],
    )
    .unwrap();

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    let (p1, aid1, aname1): (String, String, String) = conn
        .query_row(
            "SELECT provider, account_id, account_name FROM requests WHERE id='req-ld-1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(p1, "antigravity");
    assert_eq!(aid1, "local-direct:antigravity:desktop");
    assert_eq!(aname1, "桌面版");

    let (p2, aid2, aname2): (String, String, String) = conn
        .query_row(
            "SELECT provider, account_id, account_name FROM requests WHERE id='req-ld-2'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(p2, "antigravity");
    assert_eq!(aid2, "local-direct:antigravity:custom@example.com");
    assert_eq!(aname2, "我的号");

    let merged_raw: String = conn
        .query_row(
            "SELECT provider_stats FROM request_daily WHERE date='2026-11-26'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let merged: Vec<serde_json::Value> = serde_json::from_str(&merged_raw).unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0]["provider"], "antigravity");
    assert_eq!(merged[0]["requests"], 5);
    assert_eq!(merged[0]["successful"], 5);
    assert_eq!(merged[0]["tokens"], 350);
    assert_eq!(merged[0]["unpricedRequests"], 1);
}

#[test]
fn v40_to_v41_indexes_cover_checkin_requests_and_key_usage_queries() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=40 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 40).unwrap();

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    let explain = |sql: &str| -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };

    let checkin_provider = explain(
        "SELECT row_id FROM checkin_records WHERE provider = 'workbuddy' ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        checkin_provider.iter().any(|s| s.contains("idx_checkin_records_provider_ts")),
        "plan={checkin_provider:?}"
    );

    let checkin_outcome = explain(
        "SELECT row_id FROM checkin_records WHERE outcome = 'failed' ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        checkin_outcome.iter().any(|s| s.contains("idx_checkin_records_outcome_ts")),
        "plan={checkin_outcome:?}"
    );

    let checkin_source = explain(
        "SELECT row_id FROM checkin_records WHERE source = 'schedule' ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        checkin_source.iter().any(|s| s.contains("idx_checkin_records_source_ts")),
        "plan={checkin_source:?}"
    );

    let req_provider = explain(
        "SELECT row_id FROM requests WHERE provider = 'workbuddy' ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        req_provider.iter().any(|s| s.contains("idx_requests_provider_ts")),
        "plan={req_provider:?}"
    );

    let key_usage_all = explain(
        "SELECT key_id, COALESCE(SUM(CASE WHEN ts >= 100 AND ts < 200 THEN tokens ELSE 0 END), 0), \
         COALESCE(SUM(requests), 0) FROM api_key_usage_events GROUP BY key_id",
    );
    assert!(
        key_usage_all
            .iter()
            .any(|s| s.contains("USING COVERING INDEX idx_api_key_usage_events_key_ts")),
        "plan={key_usage_all:?}"
    );

    let key_usage_one = explain(
        "SELECT COALESCE(SUM(tokens), 0), COALESCE(SUM(requests), 0) \
         FROM api_key_usage_events WHERE key_id = 'k1'",
    );
    assert!(
        key_usage_one
            .iter()
            .any(|s| s.contains("USING COVERING INDEX idx_api_key_usage_events_key_ts")),
        "plan={key_usage_one:?}"
    );

    let flow_running = explain(
        "SELECT row_id FROM requests WHERE status = 0 AND error IS NULL AND ts >= 1000 \
         ORDER BY ts DESC, row_id DESC LIMIT 100",
    );
    assert!(
        flow_running.iter().any(|s| s.contains("idx_requests_status"))
            && !flow_running.iter().any(|s| s.contains("TEMP B-TREE")),
        "plan={flow_running:?}"
    );

    let flow_window = explain(
        "SELECT row_id FROM requests WHERE (status <> 0 OR error IS NOT NULL) \
         AND (ts + CASE WHEN duration_ms > 0 THEN duration_ms ELSE 0 END) >= 1000",
    );
    assert!(
        flow_window.iter().any(|s| s.contains("idx_requests_finished_ts")),
        "plan={flow_window:?}"
    );

    let replays_all = explain(
        "SELECT row_id FROM requests WHERE route IS NOT NULL ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        replays_all.iter().any(|s| s.contains("idx_requests_route_ts")),
        "plan={replays_all:?}"
    );

    let replays_model = explain(
        "SELECT row_id FROM requests WHERE route IS NOT NULL AND model = 'claude-sonnet' COLLATE NOCASE \
         ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        replays_model.iter().any(|s| s.contains("idx_requests_route_model_ts")),
        "plan={replays_model:?}"
    );
}

#[test]
fn v42_to_v43_indexes_cover_million_logs_and_requests() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=42 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 42).unwrap();

    // 插入一条旧版例行日志与一条异常插件日志，验证 v43 一次性回填 routine 与索引命中。
    conn.execute(
        "INSERT INTO logs (id, ts, level, category, message, data) \
         VALUES (1, 1700000001000, 'info', 'server', '[LocalDirect] 已导入 3 条本机直连请求', NULL), \
                (2, 1700000002000, 'error', 'account', '余额查询超时', '{\"provider\":\"workbuddy\"}')",
        [],
    )
    .unwrap();

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    let routine1: i64 = conn
        .query_row("SELECT routine FROM logs WHERE id = 1", [], |row| row.get(0))
        .unwrap();
    let routine2: i64 = conn
        .query_row("SELECT routine FROM logs WHERE id = 2", [], |row| row.get(0))
        .unwrap();
    assert_eq!(routine1, 1);
    assert_eq!(routine2, 0);

    let explain = |sql: &str| -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };

    let logs_important = explain(
        "SELECT id FROM logs WHERE level <> 'debug' AND routine = 0 ORDER BY id DESC LIMIT 50",
    );
    assert!(
        logs_important.iter().any(|s| s.contains("idx_logs_important_id")),
        "plan={logs_important:?}"
    );

    let logs_stats = explain("SELECT level, category, COUNT(*) FROM logs GROUP BY level, category");
    assert!(
        logs_stats
            .iter()
            .any(|s| s.contains("idx_logs_level_category_routine")),
        "plan={logs_stats:?}"
    );

    let logs_important_error = explain(
        "SELECT id FROM logs WHERE level <> 'debug' AND routine = 0 AND level = 'error' ORDER BY id DESC LIMIT 50",
    );
    assert!(
        logs_important_error
            .iter()
            .any(|s| s.contains("idx_logs_important_level_id")),
        "plan={logs_important_error:?}"
    );

    let req_running = explain("SELECT COUNT(*) FROM requests WHERE status = 0");
    assert!(
        req_running.iter().any(|s| s.contains("idx_requests_status")),
        "plan={req_running:?}"
    );

    let req_ok = explain(
        "SELECT row_id FROM requests WHERE status >= 200 AND status < 300 AND error IS NULL ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        req_ok.iter().any(|s| s.contains("idx_requests_ok_ts"))
            && !req_ok.iter().any(|s| s.contains("TEMP B-TREE")),
        "plan={req_ok:?}"
    );

    let req_failed = explain(
        "SELECT row_id FROM requests WHERE status <> 0 AND (status < 200 OR status >= 300 OR error IS NOT NULL) ORDER BY ts DESC, row_id DESC LIMIT 50",
    );
    assert!(
        req_failed.iter().any(|s| s.contains("idx_requests_failed_ts"))
            && !req_failed.iter().any(|s| s.contains("TEMP B-TREE")),
        "plan={req_failed:?}"
    );

    let req_non_stream = explain(
        "SELECT COUNT(*) FROM requests WHERE is_stream = 0 AND ts >= 1700000000000 AND ts < 1700001000000",
    );
    assert!(
        req_non_stream
            .iter()
            .any(|s| s.contains("idx_requests_non_stream_ts")),
        "plan={req_non_stream:?}"
    );
}

#[test]
fn v43_to_v44_adds_decode_status_preserving_existing_rows() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=43 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 43).unwrap();
    conn.execute(
        "INSERT INTO requests (ts, model, status, decode_tokens, decode_ms) \
         VALUES (1700000001000, 'deepseek-v4.1-flash', 200, 120, 600)",
        [],
    )
    .unwrap();

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    let (tokens, ms, status): (Option<i64>, Option<i64>, String) = conn
        .query_row(
            "SELECT decode_tokens, decode_ms, decode_status FROM requests WHERE ts = 1700000001000",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(tokens, Some(120));
    assert_eq!(ms, Some(600));
    assert_eq!(status, "");
}

/// 上游 v3.6.4 把 v46 定为「requests 补上下游 request id 两列」，而本 fork
/// 原先的 v46 已被占用（日志级别列）—— 两条谱系在 v46 撞号。
///
/// 后果：从**旧库**升上来的用户，`user_version` 已经走过 46，上游那条迁移
/// 永远不会执行，`downstream_request_id` / `upstream_request_id` 两列不会
/// 建出，而上游的请求日志要读写它们。
///
/// 本 fork 的 v46 已顺延到 v47，这里验证 v52 的幂等补偿能兜住。
#[test]
fn v46_collision_compensation_adds_request_id_columns_to_legacy_databases() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    // 只跑到 v45 —— 模拟「还没撞上 46」的旧库
    for v in 1..=45 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 45).unwrap();
    conn.execute(
        "INSERT INTO requests (ts, model, status) VALUES (1700000001000, 'deepseek-v4.1-flash', 200)",
        [],
    )
    .unwrap();

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    // 两列都应被补出，且旧行读出来是空串（NOT NULL DEFAULT ''）
    for column in ["downstream_request_id", "upstream_request_id"] {
        let present: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('requests') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(present, 1, "列 {column} 应存在");

        let value: String = conn
            .query_row(
                &format!("SELECT {column} FROM requests WHERE ts = 1700000001000"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(value, "", "旧行的 {column} 应为空串");
    }

    // 幂等：再跑一次补偿不应报 "duplicate column name"
    ensure_upstream_v46_request_ids(&conn).unwrap();
    ensure_upstream_v46_request_ids(&conn).unwrap();
}

/// 上游 v3.6.7 把 v47 定为 `task_plugins` 人机验证两列、v48 定为报表速度覆盖
/// 索引，与本 fork 的 v47/v48 撞号。旧库 user_version 已走过 47/48，上游那
/// 两条迁移永不执行：captcha 两列缺失 → 定时任务人机验证读写报 no such
/// column；覆盖索引缺列 → 近 24 小时速度折线退化成逐行回表。
///
/// 验证从旧库升级后 v55/v56 补偿能补齐两列与索引，且重复执行幂等。
#[test]
fn v47_v48_collision_compensation_adds_captcha_columns_and_speed_index() {
    let conn = Connection::open_in_memory().unwrap();
    // 只跑到 v46，再手工把 user_version 设为 48：模拟旧库「版本号已走过
    // 上游 v47/v48，但那两条迁移从未执行」的撞号现场。若真的 apply 到 v48，
    // captcha 两列已经被上游 v47 建出，就测不到补偿了。
    let mut cleaned = 0;
    for v in 1..=46 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 48).unwrap();

    // 补偿前两列确实不存在
    for column in ["declares_captcha", "captcha_allowed"] {
        let present: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('task_plugins') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(present, 0, "旧库不该有 {column}");
    }

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    // 两列补齐，默认值符合上游定义
    for (column, expected) in [("declares_captcha", "0"), ("captcha_allowed", "1")] {
        let present: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('task_plugins') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(present, 1, "列 {column} 应被补偿补出");

        let default: String = conn
            .query_row(
                &format!(
                    "SELECT dflt_value FROM pragma_table_info('task_plugins') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(default, expected, "{column} 默认值应与上游一致");
    }

    // 覆盖索引存在且包含速度列
    let index_sql: String = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_requests_summary'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for column in ["is_stream", "decode_tokens", "decode_status"] {
        assert!(index_sql.contains(column), "索引应覆盖 {column}");
    }

    // 幂等：重复执行补偿不应报错
    ensure_upstream_v47_task_plugins_captcha(&conn).unwrap();
    ensure_upstream_v48_summary_speed_index(&conn).unwrap();
}

/// 上游 v3.6.9 的 v49/v50/v51（本 fork 顺延到 v57/v58/v59）补请求清理标志、
/// client_ip、request_daily.client_ip_stats，并重建报表覆盖索引纳入
/// stats_cleared / cost_usd。验证旧库（fork 走到 v56）升级后这些列与索引齐全，
/// 且报表/热力图查询命中覆盖索引；重复执行幂等。
#[test]
fn v57_v58_v59_upstream_request_clear_flags_client_ip_and_report_perf() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    // 构造 fork 旧库现场：走到 v56，上游这三个新号从未执行。
    for v in 1..=56 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 56).unwrap();

    // 旧库还没有 stats_cleared / client_ip / client_ip_stats，插入时不带这些列。
    conn.execute(
        "INSERT INTO request_daily (date, requests, successful, tokens) VALUES ('2026-12-12', 1, 1, 100)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO requests (ts, model, upstream_model, status, is_test, total_tokens, cache_read_tokens, prompt_tokens, completion_tokens, cost_usd, origin) \
         VALUES (1765500000000, 'm1', 'm1', 200, 0, 100, 20, 60, 40, 0.05, 'gateway')",
        [],
    )
    .unwrap();

    // 升级前这些列确实不存在
    for (table, column) in [
        ("requests", "log_cleared"),
        ("requests", "stats_cleared"),
        ("requests", "client_ip"),
        ("request_daily", "client_ip_stats"),
    ] {
        let n: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 0, "旧库不该有 {table}.{column}");
    }

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    // 升级后四列补齐，旧行读到默认值。清理标志是 INTEGER，client_ip 是 TEXT，
    // 按各自类型读取（rusqlite 不会把 INTEGER 自动转成 String）。
    for column in ["log_cleared", "stats_cleared"] {
        let n: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('requests') WHERE name = '{column}'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "列 requests.{column} 应被补出");
        let value: i64 = conn
            .query_row(&format!("SELECT {column} FROM requests LIMIT 1"), [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, 0, "requests.{column} 旧行默认值");
    }
    let client_ip_n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('requests') WHERE name = 'client_ip'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(client_ip_n, 1, "列 requests.client_ip 应被补出");
    let client_ip: String = conn
        .query_row("SELECT client_ip FROM requests LIMIT 1", [], |row| row.get(0))
        .unwrap();
    assert_eq!(client_ip, "", "requests.client_ip 旧行默认值");
    let ip_stats: String = conn
        .query_row(
            "SELECT client_ip_stats FROM request_daily WHERE date = '2026-12-12'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(ip_stats, "[]");

    // 报表/热力图查询命中含 stats_cleared 的覆盖索引
    for origin_clause in ["", " AND origin = 'gateway'", " AND origin = 'local_direct'"] {
        let queries = [
            format!(
                "SELECT ts, model, upstream_model, total_tokens, cache_read_tokens, prompt_tokens, \
                 completion_tokens, (status >= 200 AND status < 300 AND error IS NULL), \
                 origin, is_stream, decode_tokens, decode_ms, decode_status, duration_ms, first_response_ms \
                 FROM requests WHERE ts >= 1765400000000 AND ts <= 1765600000000 \
                 AND is_test = 0 AND status <> 0 AND stats_cleared = 0{origin_clause}"
            ),
            format!(
                "SELECT COALESCE(SUM(CASE WHEN ts >= 1765450000000 THEN cache_read_tokens END), 0), \
                 COALESCE(SUM(CASE WHEN ts >= 1765450000000 THEN prompt_tokens END), 0) \
                 FROM requests WHERE ts >= 1765400000000 AND ts <= 1765600000000 \
                 AND is_test = 0 AND stats_cleared = 0{origin_clause}"
            ),
            format!(
                "SELECT CAST(((ts - 1765400000000) * 371) / 200000000 AS INTEGER) AS bucket, \
                 COUNT(*) AS requests, COALESCE(SUM(total_tokens), 0) AS tokens, \
                 COALESCE(SUM(CASE WHEN cost_usd > 0 THEN cost_usd ELSE 0.0 END), 0.0) AS cost_usd \
                 FROM requests WHERE ts >= 1765400000000 AND ts < 1765600000000 \
                 AND is_test = 0 AND status <> 0 AND stats_cleared = 0{origin_clause} \
                 GROUP BY bucket ORDER BY bucket ASC"
            ),
        ];
        for query in queries {
            let plan: Vec<String> = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
                .unwrap()
                .query_map([], |row| row.get(3))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(
                plan.iter().any(|step| {
                    step.contains("USING COVERING INDEX idx_requests_summary")
                        && step.contains("stats_cleared=?")
                }),
                "query={query}, plan={plan:?}"
            );
        }
    }

    // 幂等：三个迁移重复执行不应报错
    v49_upgrade_request_clear_flags(&conn).unwrap();
    v50_upgrade_request_client_ip(&conn).unwrap();
    v51_upgrade_report_perf(&conn).unwrap();
}

/// 上游 v3.7.2 新增 v52（13 个请求日志索引纳入 log_cleared 尾列）与 fork v52 撞号，
/// 挂到新号 v60。构造 fork 旧库现场：走到 v59（此时 log_cleared / is_stream 均已具备，
/// 但 13 个请求日志索引尚未纳入 log_cleared），升级到 v60 后查询命中覆盖索引；
/// 重复执行幂等。
#[test]
fn v60_upstream_log_cleared_request_indexes() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=59 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 59).unwrap();

    // 依赖列在 v60 之前已由 fork 迁移链补齐
    for (table, column) in [
        ("requests", "log_cleared"),
        ("requests", "is_stream"),
        ("requests", "stats_cleared"),
    ] {
        let n: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = '{column}'"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "v60 之前应已有 {table}.{column}");
    }

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    let queries = [
        ("SELECT COUNT(*) FROM requests WHERE log_cleared = 0", "idx_requests_ts"),
        ("SELECT COUNT(*) FROM requests WHERE log_cleared = 0 AND ts >= 1765400000000", "idx_requests_ts"),
        ("SELECT COUNT(*) FROM requests WHERE status = 0 AND log_cleared = 0", "idx_requests_status"),
        ("SELECT model, COUNT(*) FROM requests WHERE log_cleared = 0 AND model <> '' GROUP BY model", "idx_requests_model_ts"),
        ("SELECT upstream_model, COUNT(*) FROM requests WHERE log_cleared = 0 AND upstream_model <> '' GROUP BY upstream_model", "idx_requests_upstream_model_ts"),
        ("SELECT provider, COUNT(*) FROM requests WHERE log_cleared = 0 AND provider <> '' GROUP BY provider", "idx_requests_provider_ts"),
    ];
    for (query, idx) in queries {
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter().any(|step| step.contains("USING COVERING INDEX") && step.contains(idx)),
            "query={query}, expect covering {idx}, plan={plan:?}"
        );
    }

    // 幂等：v60 重复执行不应报错
    conn.execute_batch(include_str!("schema_v52_log_cleared_indexes.sql")).unwrap();
}

/// 上游 v3.7.8 新增 v53（`debug_traffic` 补 `capture_mode` / `error_attempts`）与本 fork
/// 原 v53 撞号，挂到新号 v61。构造 fork 旧库现场：走到 v60，升级到 v61 后两列补齐、
/// 旧行读默认值，且重复执行幂等。
#[test]
fn v61_upstream_debug_traffic_capture_mode_and_error_attempts() {
    let conn = Connection::open_in_memory().unwrap();
    let mut cleaned = 0;
    for v in 1..=60 {
        apply_version(&conn, v, &mut cleaned).unwrap();
    }
    conn.pragma_update(None, "user_version", 60).unwrap();

    conn.execute(
        "INSERT INTO debug_traffic (id, ts, url, provider) VALUES ('t1', 1765500000000, 'https://example.com', 'test')",
        [],
    )
    .unwrap();

    // 撞号现场：旧库没有上游 v53 的两列
    for column in ["capture_mode", "error_attempts"] {
        let n: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM pragma_table_info('debug_traffic') WHERE name = '{column}'"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 0, "旧库不该有 debug_traffic.{column}");
    }

    migrate(&conn).unwrap();
    assert_eq!(version(&conn), SCHEMA_VERSION);

    for (column, expected) in [("capture_mode", "all"), ("error_attempts", "[]")] {
        let n: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM pragma_table_info('debug_traffic') WHERE name = '{column}'"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "列 debug_traffic.{column} 应被补出");
        let value: String = conn
            .query_row(&format!("SELECT {column} FROM debug_traffic WHERE id = 't1'"), [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, expected, "旧行 {column} 默认值");
    }

    // 幂等：重复执行不应报 duplicate column name
    v53_upgrade_debug_traffic_error_attempts(&conn).unwrap();
    v53_upgrade_debug_traffic_error_attempts(&conn).unwrap();
}

/// 上游 v3.7.8 新增的 `panelSafeEntry` 以及前序安全/指纹固定键必须登记进 fork 的
/// `RESERVED_KV_KEYS`，否则保存网关配置时会被当作过期键清理，导致安全入口等状态丢失。
#[test]
fn reserved_keys_include_upstream_panel_safety_and_fingerprint_keys() {
    for key in [
        "modelFingerprintRecords",
        "panelIpBlacklist",
        "panelIpWhitelist",
        "panelSafeEntry",
    ] {
        assert!(is_reserved(key), "固定键 {key} 应登记在 RESERVED_KV_KEYS 中");
    }
}
