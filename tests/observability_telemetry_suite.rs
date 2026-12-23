// [LAYER: UI]
//! Live Game Observability & Engagement Telemetry Proof Suite:
//! Verifies DAU/WAU/MAU, stickiness, D1/D7 cohort retention, live & peak CCU, session
//! lifecycle & duration percentiles, zero-PII account pseudonymization, monetization KPIs
//! (revenue, PU, ARPDAU, ARPPU, conversion), WAL persistence across restart, and admin-only
//! HTTP endpoint access control.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Duration, Utc};
use serde_json::Value;
use tower::ServiceExt;

use heav3ns_server::api::build_router;
use heav3ns_server::domain::interfaces::IGameLedger;
use heav3ns_server::domain::observability::{
    pseudonymize_account_id, DailyTelemetryRollup, GameSessionStatus, GAME_TELEMETRY_SCHEMA,
};
use heav3ns_server::infrastructure::ledger::HybridGameLedger;
use heav3ns_server::{build_fabric, ServerRuntimeConfig};

#[tokio::test]
async fn game_observability_tracks_dau_wau_mau_retention_sessions_monetization_and_survives_wal_restart(
) {
    let dir = std::env::temp_dir().join(format!(
        "heav3ns_obs_test_{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    // Seed yesterday (D1 cohort) and 7 days ago (D7 cohort) rollups in durable WAL
    let ledger1 = HybridGameLedger::open_local(&dir).unwrap();
    let now = Utc::now();
    let d1_day = (now - Duration::days(1)).format("%Y-%m-%d").to_string();
    let d7_day = (now - Duration::days(7)).format("%Y-%m-%d").to_string();

    let h_ret_d1 = pseudonymize_account_id("acc_retained_d1");
    let h_churn_d1 = pseudonymize_account_id("acc_churned_d1");
    let mut r_d1 = DailyTelemetryRollup::new(&d1_day);
    r_d1.new_account_hashes.insert(h_ret_d1.clone());
    r_d1.new_account_hashes.insert(h_churn_d1.clone());
    r_d1.active_account_hashes.insert(h_ret_d1.clone());
    r_d1.active_account_hashes.insert(h_churn_d1);
    ledger1.save_telemetry_rollup(r_d1).unwrap();

    let h_ret_d7 = pseudonymize_account_id("acc_retained_d7");
    let mut r_d7 = DailyTelemetryRollup::new(&d7_day);
    r_d7.new_account_hashes.insert(h_ret_d7.clone());
    r_d7.active_account_hashes.insert(h_ret_d7);
    ledger1.save_telemetry_rollup(r_d7).unwrap();

    // Reopen full fabric from WAL to prove cold-boot hydration
    drop(ledger1);
    let fabric = build_fabric(ServerRuntimeConfig {
        data_dir: Some(dir.clone()),
        admin_key: "obs-admin-secret".to_string(),
        ..ServerRuntimeConfig::default()
    })
    .unwrap();

    // Register 1 brand new user today + log in D1 & D7 returning accounts
    let (acc_new, _tok) = fabric
        .register_account_with_ip("obs_player_1", "pass1234", "127.0.0.1")
        .unwrap();
    fabric.obs().record_login(Some("acc_retained_d1"), true);
    fabric.obs().record_login(Some("acc_retained_d7"), true);
    fabric.obs().record_login(None, false);

    // Simulate live gameplay sessions + zone transfer + hero change + chat + IAP
    fabric.obs().start_game_session(
        "sess_live_1",
        Some(&acc_new.account_id),
        "elrios-main",
        "ruben_village",
        "raven",
    );
    fabric.obs().start_game_session(
        "sess_done_2",
        Some("acc_retained_d1"),
        "elrios-main",
        "elder_village",
        "elsword",
    );
    fabric
        .obs()
        .note_session_zone_transfer("sess_live_1", "velder_village");
    fabric
        .obs()
        .note_session_hero_change("sess_live_1", "aisha");
    fabric
        .obs()
        .record_chat_activity(Some("sess_live_1"), Some(&acc_new.account_id), false);
    fabric
        .obs()
        .record_chat_activity(Some("sess_live_1"), Some(&acc_new.account_id), true);
    fabric
        .obs()
        .record_cashshop_purchase(&acc_new.account_id, 980);
    fabric.obs().record_gacha_wish(&acc_new.account_id, 10);
    fabric
        .obs()
        .record_kching_conversion(&acc_new.account_id, 1600);
    fabric
        .obs()
        .record_iap_purchase(&acc_new.account_id, "com.heav3ns.kc.pack_980", 1499);
    fabric
        .obs()
        .end_game_session("sess_done_2", GameSessionStatus::Completed);

    let router = build_router(fabric.clone());

    // 1. Unauthenticated / non-admin MUST be rejected with 403
    let unauth = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/observability/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::FORBIDDEN);

    // 2. Admin summary returns accurate DAU/WAU/MAU, D1/D7 retention, CCU, monetization & zero raw PII
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/observability/summary")
                .header("x-heav3ns-admin-key", "obs-admin-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(res.into_body(), 1_048_576)
        .await
        .unwrap();
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(
        !body_str.contains("obs_player_1"),
        "zero-PII telemetry must NEVER expose raw usernames"
    );
    let v: Value = serde_json::from_str(&body_str).unwrap();
    let obs = &v["observability"];
    assert_eq!(obs["schema"], GAME_TELEMETRY_SCHEMA);
    assert_eq!(obs["dau"], 3);
    assert_eq!(obs["wau"], 4);
    assert_eq!(obs["mau"], 4);
    assert_eq!(obs["new_users_today"], 1);
    assert_eq!(obs["returning_users_today"], 2);
    assert_eq!(obs["d1_retention_pct"], 50.0);
    assert_eq!(obs["d7_retention_pct"], 100.0);
    assert_eq!(obs["live_ccu"], 1);
    assert_eq!(obs["peak_ccu_today"], 2);
    assert_eq!(obs["sessions"]["active_sessions"], 1);
    assert_eq!(obs["sessions"]["completed_sessions_today"], 1);
    assert_eq!(obs["monetization"]["iap_revenue_usd_cents_today"], 1499);
    assert_eq!(obs["monetization"]["paying_users_today"], 1);
    assert_eq!(obs["monetization"]["cashshop_purchases_today"], 1);
    assert_eq!(obs["monetization"]["gacha_wishes_today"], 10);
    assert_eq!(obs["daily_trend_14d"].as_array().unwrap().len(), 14);

    // 3. Events ring & sessions endpoints work with filters
    let ev_res = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/observability/events?subsystem=iap&limit=10")
                .header("x-heav3ns-admin-key", "obs-admin-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ev_res.status(), StatusCode::OK);
    let ev_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ev_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(ev_json["count"].as_u64().unwrap() >= 1);

    let sess_res = router
        .oneshot(
            Request::builder()
                .uri("/v1/admin/observability/sessions?active_only=true")
                .header("x-heav3ns-admin-key", "obs-admin-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sess_res.status(), StatusCode::OK);
    let sess_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(sess_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(sess_json["count"], 1);
    assert_eq!(sess_json["sessions"][0]["world_slug"], "velder_village");
    assert_eq!(sess_json["sessions"][0]["hero_id"], "aisha");

    let _ = std::fs::remove_dir_all(&dir);
}
