mod players;
mod tracks;
mod ws;

use crate::state::{AppState, now_ms};
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, patch, post};
use axum::{Json, Router, middleware};
use cantus_plugin_api::proto::HttpRequest as PluginHttpRequest;
use cantus_protocol::{ErrorResponse, Git, Info, RoutePlannerFreeAddress, Version};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use tower_http::trace::TraceLayer;

pub fn build_router(state: Arc<AppState>) -> Router {
    let api = Router::new()
        .route("/version", get(get_version))
        .route("/v4/info", get(get_info))
        .route("/v4/stats", get(get_stats))
        .route("/v4/loadtracks", get(tracks::load_tracks))
        .route("/v4/loadsearch", get(tracks::load_search))
        .route("/v4/lyrics", get(tracks::get_lyrics))
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}/track/lyrics",
            get(tracks::get_player_lyrics),
        )
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}/lyrics/subscribe",
            post(tracks::subscribe_lyrics).delete(tracks::unsubscribe_lyrics),
        )
        .route("/v4/decodetrack", get(tracks::decode_track))
        .route("/v4/decodetracks", post(tracks::decode_tracks))
        .route("/v4/sessions/{session_id}", patch(players::update_session))
        .route(
            "/v4/sessions/{session_id}/players",
            get(players::get_players),
        )
        .route(
            "/v4/sessions/{session_id}/players/{guild_id}",
            get(players::get_player)
                .patch(players::update_player)
                .delete(players::destroy_player),
        )
        .route("/v4/routeplanner/status", get(routeplanner_status))
        .route(
            "/v4/routeplanner/free/address",
            post(routeplanner_free_addr),
        )
        .route("/v4/routeplanner/free/all", post(routeplanner_free_all))
        .route("/v4/plugins/{plugin}/{*path}", any(plugin_http_proxy))
        .route("/v4/websocket", get(ws::ws_handler))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            auth_middleware,
        ));

    let mut router = api;
    if state.config.metrics.prometheus.enabled {
        let ep = state.config.metrics.prometheus.endpoint.clone();
        router = router.route(&ep, get(get_metrics));
    }

    router.layer(TraceLayer::new_for_http()).with_state(state)
}

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let path = req.uri().path().to_string();
    let expected = &state.config.lavalink.server.password;
    let provided = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok());

    if provided != Some(expected.as_str()) {
        return Err(json_error(
            StatusCode::UNAUTHORIZED,
            "Invalid password.",
            &path,
        ));
    }
    Ok(next.run(req).await)
}

pub(super) struct ApiError(Box<Response>);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        *self.0
    }
}

pub(super) fn json_error(status: StatusCode, message: &str, path: &str) -> ApiError {
    let body = ErrorResponse {
        timestamp: now_ms(),
        status: status.as_u16(),
        error: status.canonical_reason().unwrap_or("Error").to_string(),
        trace: None,
        message: message.to_string(),
        path: path.to_string(),
    };
    ApiError(Box::new((status, Json(body)).into_response()))
}

async fn get_version() -> &'static str {
    "4.0.0"
}

async fn get_info(State(state): State<Arc<AppState>>) -> Json<Info> {
    let disabled = state.config.disabled_filters();
    let all_filters = [
        "volume",
        "equalizer",
        "karaoke",
        "timescale",
        "tremolo",
        "vibrato",
        "distortion",
        "rotation",
        "channelMix",
        "lowPass",
    ];
    let mut filters: Vec<String> = all_filters
        .into_iter()
        .filter(|f| !disabled.iter().any(|d| d == f))
        .map(str::to_string)
        .collect();
    filters.extend(state.plugin_host.dsp_factories.keys().cloned());

    let mut plugins = state.plugin_host.plugin_infos.clone();
    for builtin in ["lavasearch-plugin", "lavalyrics-plugin", "lavasrc-plugin"] {
        if !plugins.iter().any(|p| p.name == builtin) {
            plugins.push(cantus_protocol::PluginInfo {
                name: builtin.into(),
                version: "1.0.0".into(),
            });
        }
    }

    Json(Info {
        version: Version::from_semver("4.0.0"),
        build_time: 0,
        git: Git {
            branch: "main".into(),
            commit: "cantus".into(),
            commit_time: 0,
        },
        jvm: "rustc-native".into(),
        lavaplayer: "cantus-audio-0.1.0".into(),
        source_managers: state.sources.source_names(),
        filters,
        plugins,
    })
}

async fn get_stats(State(state): State<Arc<AppState>>) -> Json<cantus_protocol::Stats> {
    Json(state.collect_stats(false))
}

async fn routeplanner_status(State(state): State<Arc<AppState>>) -> Response {
    state
        .route_planner
        .as_ref()
        .and_then(|rp| rp.status())
        .map_or_else(
            || StatusCode::NO_CONTENT.into_response(),
            |st| Json(st).into_response(),
        )
}

async fn routeplanner_free_addr(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RoutePlannerFreeAddress>,
) -> Result<StatusCode, ApiError> {
    let Some(rp) = &state.route_planner else {
        return Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Route planner is not enabled.",
            "/v4/routeplanner/free/address",
        ));
    };
    let ip: IpAddr = body.address.parse().map_err(|_| {
        json_error(
            StatusCode::BAD_REQUEST,
            "Invalid IP address.",
            "/v4/routeplanner/free/address",
        )
    })?;
    rp.free_address(ip);
    Ok(StatusCode::NO_CONTENT)
}

async fn routeplanner_free_all(State(state): State<Arc<AppState>>) -> Result<StatusCode, ApiError> {
    let Some(rp) = &state.route_planner else {
        return Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Route planner is not enabled.",
            "/v4/routeplanner/free/all",
        ));
    };
    rp.free_all();
    Ok(StatusCode::NO_CONTENT)
}

async fn plugin_http_proxy(
    State(state): State<Arc<AppState>>,
    Path((plugin, subpath)): Path<(String, String)>,
    req: Request,
) -> Response {
    let method = req.method().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let mut headers = HashMap::new();
    for (k, v) in req.headers() {
        if let Ok(val) = v.to_str() {
            headers.insert(k.to_string(), val.to_string());
        }
    }
    let body: Bytes = axum::body::to_bytes(req.into_body(), 10 * 1024 * 1024)
        .await
        .unwrap_or_default();

    let plugin_req = PluginHttpRequest {
        method,
        path: format!("/{subpath}"),
        query,
        headers,
        body: body.to_vec(),
    };

    match state.plugin_host.handle_http(&plugin, plugin_req).await {
        Some(Ok(resp)) => {
            let status = u16::try_from(resp.status)
                .ok()
                .and_then(|c| StatusCode::from_u16(c).ok())
                .unwrap_or(StatusCode::OK);
            (status, resp.body).into_response()
        }
        Some(Err(e)) => json_error(
            StatusCode::BAD_GATEWAY,
            &e.to_string(),
            &format!("/v4/plugins/{plugin}/{subpath}"),
        )
        .into_response(),
        None => json_error(
            StatusCode::NOT_FOUND,
            "Plugin not found.",
            &format!("/v4/plugins/{plugin}/{subpath}"),
        )
        .into_response(),
    }
}

async fn get_metrics(State(state): State<Arc<AppState>>) -> String {
    let st = state.collect_stats(false);
    format!(
        "# HELP lavalink_players_total Total number of players\n\
         # TYPE lavalink_players_total gauge\n\
         lavalink_players_total {}\n\
         # HELP lavalink_playing_players Number of playing players\n\
         # TYPE lavalink_playing_players gauge\n\
         lavalink_playing_players {}\n\
         # HELP lavalink_uptime_ms Server uptime in milliseconds\n\
         # TYPE lavalink_uptime_ms counter\n\
         lavalink_uptime_ms {}\n",
        st.players, st.playing_players, st.uptime
    )
}
