// [LAYER: UI]
//! Authoritative Axum HTTP / WebSocket / SSE router composition for `heav3ns-server`.

use axum::middleware::from_fn;
use axum::routing::{delete, get, post, put};
use axum::Router;

use crate::core::HeavensGameFabric;
use crate::ui::middleware::security_and_cors_middleware;
use crate::ui::{
    routes_admin, routes_assets, routes_auth, routes_health, routes_iap, routes_matchmaking,
    routes_profile, routes_social, routes_tunnels, routes_world,
};

pub fn build_router(fabric: HeavensGameFabric) -> Router {
    Router::new()
        // Health, readiness & client online bootstrap
        .route("/health", get(routes_health::health))
        .route("/healthz", get(routes_health::health))
        .route("/readyz", get(routes_health::readyz))
        .route("/v1/bootstrap", get(routes_health::bootstrap))
        // Auth & sessions (including legacy idempotent /v1/login/register)
        .route("/v1/login/register", post(routes_auth::legacy_register))
        .route("/v1/auth/register", post(routes_auth::register))
        .route("/v1/auth/login", post(routes_auth::login))
        .route("/v1/auth/logout", post(routes_auth::logout))
        .route(
            "/v1/auth/revoke-all",
            post(routes_auth::revoke_all_sessions),
        )
        .route("/v1/auth/me", get(routes_auth::me))
        .route("/v1/auth/account", delete(routes_auth::delete_account))
        // Cloud profile, 16-slot Lv.65 roster, inventory, cash shop, economy, companions, skills, poses
        .route(
            "/v1/profile/state",
            get(routes_profile::get_profile_state).put(routes_profile::put_profile_state),
        )
        .route(
            "/v1/roster/characters",
            get(routes_profile::list_characters).post(routes_profile::create_character),
        )
        .route(
            "/v1/roster/characters/:unit_uid",
            delete(routes_profile::delete_character),
        )
        .route("/v1/roster/select", put(routes_profile::select_character))
        .route(
            "/v1/cashshop/purchase",
            post(routes_profile::cashshop_purchase),
        )
        .route(
            "/v1/cashshop/locker/claim",
            post(routes_profile::cashshop_locker_claim),
        )
        .route("/v1/economy/wish", post(routes_profile::economy_wish))
        .route(
            "/v1/economy/convert-kc",
            post(routes_iap::convert_kching_to_astrals),
        )
        // Mobile In-App Purchases (Apple StoreKit 2 + Google Play Billing v7 + Webhooks)
        .route("/v1/iap/catalog", get(routes_iap::get_iap_catalog))
        .route("/v1/iap/apple/verify", post(routes_iap::verify_apple_iap))
        .route("/v1/iap/google/verify", post(routes_iap::verify_google_iap))
        .route(
            "/v1/iap/sandbox/verify",
            post(routes_iap::verify_sandbox_iap),
        )
        .route("/v1/iap/restore", post(routes_iap::restore_purchases))
        .route("/v1/iap/promo/redeem", post(routes_iap::redeem_promo_code))
        .route(
            "/v1/webhooks/apple/notifications",
            post(routes_iap::apple_server_notifications_webhook),
        )
        .route(
            "/v1/webhooks/google/rtdn",
            post(routes_iap::google_rtdn_webhook),
        )
        // Social: Guilds, Sparring/RP rooms, Presence, Chat, SSE stream
        .route(
            "/v1/guilds",
            get(routes_social::list_guilds).post(routes_social::create_guild),
        )
        .route("/v1/guilds/:guild_id/join", post(routes_social::join_guild))
        .route(
            "/v1/guilds/:guild_id/leave",
            post(routes_social::leave_guild),
        )
        .route(
            "/v1/sparring/rooms",
            get(routes_social::list_sparring_rooms).post(routes_social::create_sparring_room),
        )
        .route(
            "/v1/sparring/rooms/:room_id",
            get(routes_social::get_sparring_room),
        )
        .route(
            "/v1/sparring/rooms/:room_id/join",
            post(routes_social::join_sparring_room),
        )
        .route(
            "/v1/sparring/rooms/:room_id/leave",
            post(routes_social::leave_sparring_room),
        )
        .route(
            "/v1/sparring/rooms/:room_id/chronicle",
            post(routes_social::append_chronicle),
        )
        .route("/v1/presence", get(routes_social::list_presence))
        .route(
            "/v1/presence/heartbeat",
            post(routes_social::heartbeat_presence),
        )
        .route("/v1/chat/send", post(routes_social::send_chat))
        .route("/v1/events/stream", get(routes_social::events_stream))
        // Matchmaking (exact HEAV3NS-CLIENT contracts)
        .route(
            "/v1/pvp/arena/enqueue",
            post(routes_matchmaking::pvp_enqueue),
        )
        .route(
            "/v1/pvp/arena/queue/:unit_uid",
            get(routes_matchmaking::pvp_poll).delete(routes_matchmaking::pvp_cancel),
        )
        .route(
            "/v1/pvp/arena/heartbeat/:unit_uid",
            post(routes_matchmaking::pvp_heartbeat),
        )
        .route(
            "/api/dungeon/queue",
            post(routes_matchmaking::dungeon_enqueue),
        )
        .route(
            "/api/dungeon/queue/cancel",
            post(routes_matchmaking::dungeon_cancel),
        )
        .route(
            "/api/dungeon/queue/:unit_uid",
            get(routes_matchmaking::dungeon_poll),
        )
        .route(
            "/v1/dungeon/queue",
            post(routes_matchmaking::dungeon_enqueue),
        )
        .route(
            "/v1/dungeon/queue/cancel",
            post(routes_matchmaking::dungeon_cancel),
        )
        .route(
            "/v1/dungeon/queue/:unit_uid",
            get(routes_matchmaking::dungeon_poll),
        )
        // Live KNC TCP, CKTDNUDP & Shared-World Town Instance WebSocket tunnels
        .route("/v1/tcp-tunnel/:port", get(routes_tunnels::tcp_tunnel_ws))
        .route("/v1/udp-tunnel/:port", get(routes_tunnels::udp_tunnel_ws))
        .route(
            "/v1/world/ws/:world_slug",
            get(routes_world::world_instance_ws),
        )
        .route(
            "/v1/worlds/instances",
            get(routes_world::list_world_instances),
        )
        // Content-addressed public CDN assets
        .route("/v1/assets/*path", get(routes_assets::get_public_asset))
        .route(
            "/staging/assets/*path",
            get(routes_assets::get_public_asset),
        )
        // Fail-closed Platform Admin security forensics, containment & operations command center
        .route(
            "/v1/admin/security/telemetry",
            get(routes_admin::security_telemetry),
        )
        .route(
            "/v1/admin/security/containment",
            get(routes_admin::get_economic_containment).put(routes_admin::put_economic_containment),
        )
        .route("/v1/admin/audit", get(routes_admin::recent_audit))
        .route("/v1/admin/chat/logs", get(routes_admin::recent_chat_logs))
        .route(
            "/v1/admin/observability/summary",
            get(routes_admin::observability_summary),
        )
        .route(
            "/v1/admin/observability/events",
            get(routes_admin::observability_events),
        )
        .route(
            "/v1/admin/observability/sessions",
            get(routes_admin::observability_sessions),
        )
        .route(
            "/v1/admin/accounts/:account_id/contain",
            post(routes_admin::contain_account),
        )
        .route(
            "/v1/admin/realms/telemetry",
            get(routes_admin::realms_telemetry),
        )
        .route(
            "/v1/admin/realms/:realm_id/quarantine",
            post(routes_admin::set_realm_quarantine),
        )
        .route(
            "/v1/admin/realms/:realm_id/quota",
            put(routes_admin::set_realm_quota),
        )
        .route(
            "/v1/admin/infra/telemetry",
            get(routes_admin::infra_telemetry),
        )
        .route(
            "/v1/admin/infra/workload",
            get(routes_admin::infra_workload),
        )
        .route(
            "/v1/admin/infra/workload/reconcile",
            post(routes_admin::infra_workload_reconcile),
        )
        .route(
            "/v1/admin/infra/lifecycle",
            post(routes_admin::infra_lifecycle),
        )
        .route("/v1/admin/infra/sweep", post(routes_admin::infra_sweep))
        .route("/v1/admin/queue/dlq", get(routes_admin::queue_dlq_list))
        .route(
            "/v1/admin/queue/dlq/replay",
            post(routes_admin::queue_dlq_replay),
        )
        .route("/v1/admin/queue/heal", post(routes_admin::queue_heal))
        .route(
            "/v1/admin/settlement/audit",
            get(routes_admin::settlement_audit),
        )
        .route(
            "/v1/admin/settlement/outcomes",
            get(routes_admin::settlement_outcomes),
        )
        .route(
            "/v1/admin/sessions/bridge",
            get(routes_admin::session_bridge_status),
        )
        .route(
            "/v1/admin/infra/partitions",
            get(routes_admin::infra_partitions),
        )
        .route(
            "/v1/admin/persistence/dr/verify",
            get(routes_admin::persistence_dr_verify),
        )
        .route(
            "/v1/admin/persistence/mirror/replay",
            post(routes_admin::persistence_mirror_replay),
        )
        .route(
            "/v1/admin/persistence/compact",
            post(routes_admin::persistence_compact),
        )
        .route(
            "/v1/admin/promo-codes",
            get(routes_admin::list_promo_codes).post(routes_admin::upsert_promo_code),
        )
        .route(
            "/v1/admin/promo-codes/:code/deactivate",
            post(routes_admin::deactivate_promo_code),
        )
        .route(
            "/internal/storage/maintenance",
            post(routes_admin::internal_storage_maintenance),
        )
        .layer(from_fn(security_and_cors_middleware))
        .with_state(fabric)
}
