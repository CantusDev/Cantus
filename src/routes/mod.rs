mod players;
pub(crate) use players::{destroy_player_state, update_player_state, update_session_state};
mod tracks;
mod ws;

use crate::state::{AppState, now_ms};
use axum::body::{Body, Bytes};
use axum::extract::{Path, Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, patch, post};
use axum::{Json, Router, middleware};
use cantus_plugin_api::proto::HttpRequest as PluginHttpRequest;
use cantus_plugin_host::{PluginHttpStream, PluginRouteResolution, PluginRuntimeStatus};
use cantus_protocol::{ErrorResponse, Git, Info, PluginInfo, RoutePlannerFreeAddress, Version};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tower_http::trace::TraceLayer;

pub fn build_router(state: Arc<AppState>) -> Router {
    let internal = &state.config.lavalink.server.internal_plugins;
    let mut api = Router::new()
        .route("/version", get(get_version))
        .route("/v4/info", get(get_info))
        .route("/v4/stats", get(get_stats))
        .route("/v4/loadtracks", get(tracks::load_tracks))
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
        .route("/v4/plugins/status", get(plugin_status))
        .route("/v4/plugins/{plugin}/logs", get(plugin_logs))
        .route("/v4/plugins/{plugin}/{*path}", any(plugin_http_proxy))
        .route("/v4/websocket", get(ws::ws_handler))
        .route("/", get(old_websocket))
        .route("/v3/websocket", get(old_websocket));

    if internal.search {
        api = api.route("/v4/loadsearch", get(tracks::load_search));
    }
    if internal.lyrics {
        api = api
            .route("/v4/lyrics", get(tracks::get_lyrics))
            .route(
                "/v4/sessions/{session_id}/players/{guild_id}/track/lyrics",
                get(tracks::get_player_lyrics),
            )
            .route(
                "/v4/sessions/{session_id}/players/{guild_id}/lyrics/subscribe",
                post(tracks::subscribe_lyrics).delete(tracks::unsubscribe_lyrics),
            );
    }

    if state.plugin_host.has_root_routes() {
        api = api.fallback(plugin_root_http);
    }

    let api = api.layer(middleware::from_fn_with_state(
        Arc::clone(&state),
        auth_middleware,
    ));

    let mut router = api;
    if state.config.metrics.prometheus.enabled {
        let ep = state.config.metrics.prometheus.endpoint.clone();
        router = router.route(&ep, get(get_metrics));
    }
    router = router.route("/health", get(health));

    router
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(trace_query))
        .layer(middleware::from_fn(add_api_version_header))
        .with_state(state)
}

async fn add_api_version_header(req: Request, next: Next) -> Response {
    let mut response = next.run(req).await;
    response.headers_mut().insert(
        axum::http::header::HeaderName::from_static("lavalink-api-version"),
        axum::http::HeaderValue::from_static("4"),
    );
    response
}

async fn old_websocket() {
    tracing::warn!(
        "This is the old Lavalink websocket endpoint. Please use /v4/websocket instead."
    );
}

async fn health(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    let players: usize = state
        .sessions
        .read()
        .values()
        .map(|session| session.lock().players.len())
        .sum();
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "uptimeSeconds": state.started_at.elapsed().as_secs(),
        "players": players,
    }))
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
            if provided.is_some() {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::UNAUTHORIZED
            },
            if provided.is_some() {
                "Invalid password."
            } else {
                "Missing password."
            },
            &path,
        ));
    }
    Ok(next.run(req).await)
}

pub(crate) struct ApiError {
    status: StatusCode,
    message: String,
    response: Box<Response>,
}

impl ApiError {
    pub(crate) const fn status(&self) -> StatusCode {
        self.status
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        *self.response
    }
}

tokio::task_local! {
    static TRACE_REQUESTED: bool;
}

#[track_caller]
pub(super) fn json_error(status: StatusCode, message: &str, path: &str) -> ApiError {
    let trace = TRACE_REQUESTED
        .try_with(|requested| *requested)
        .unwrap_or(false)
        .then(|| error_trace(std::panic::Location::caller()));
    let body = ErrorResponse {
        timestamp: now_ms(),
        status: status.as_u16(),
        error: status.canonical_reason().unwrap_or("Error").to_string(),
        trace,
        message: message.to_string(),
        path: path.to_string(),
    };
    ApiError {
        status,
        message: message.to_string(),
        response: Box::new((status, Json(body)).into_response()),
    }
}

fn error_trace(location: &std::panic::Location<'_>) -> String {
    let mut trace = format!("at {}:{}", location.file(), location.line());
    let backtrace = std::backtrace::Backtrace::capture();
    if matches!(
        backtrace.status(),
        std::backtrace::BacktraceStatus::Captured
    ) {
        trace.push('\n');
        trace.push_str(&backtrace.to_string());
    }
    trace
}

async fn trace_query(req: Request, next: Next) -> Response {
    let requested = req.uri().query().is_some_and(|query| {
        query
            .split('&')
            .any(|pair| pair.split_once('=') == Some(("trace", "true")))
    });
    TRACE_REQUESTED.scope(requested, next.run(req)).await
}

async fn get_version() -> &'static str {
    "4.0.0"
}

fn with_compat_plugins(
    mut plugins: Vec<PluginInfo>,
    search_enabled: bool,
    lyrics_enabled: bool,
) -> Vec<PluginInfo> {
    let compat = [
        ("lavasrc-plugin", true),
        ("lavalyrics-plugin", lyrics_enabled),
        ("lavasearch-plugin", search_enabled),
    ];
    for (name, enabled) in compat {
        if enabled && !plugins.iter().any(|plugin| plugin.name == name) {
            plugins.push(PluginInfo {
                name: name.to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            });
        }
    }
    plugins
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

    let internal = &state.config.lavalink.server.internal_plugins;
    let plugins = with_compat_plugins(
        state.plugin_host.plugin_infos.clone(),
        internal.search,
        internal.lyrics,
    );

    Json(Info {
        version: Version::from_semver("4.0.0"),
        build_time: option_env!("CANTUS_BUILD_TIME_MS")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        git: Git {
            branch: option_env!("CANTUS_GIT_BRANCH").unwrap_or("unknown").into(),
            commit: option_env!("CANTUS_GIT_COMMIT").unwrap_or("unknown").into(),
            commit_time: option_env!("CANTUS_GIT_COMMIT_TIME_MS")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
        },
        jvm: format!("rustc-{}", env!("CARGO_PKG_VERSION")),
        lavaplayer: format!("cantus-audio-{}", env!("CARGO_PKG_VERSION")),
        source_managers: state.sources.source_names(),
        filters,
        plugins,
    })
}

async fn get_stats(State(state): State<Arc<AppState>>) -> Json<cantus_protocol::Stats> {
    Json(state.collect_stats(false))
}

async fn plugin_status(State(state): State<Arc<AppState>>) -> Json<Vec<PluginRuntimeStatus>> {
    Json(state.plugin_host.status())
}

async fn plugin_logs(State(state): State<Arc<AppState>>, Path(plugin): Path<String>) -> Response {
    state.plugin_host.stderr_tail(&plugin).map_or_else(
        || (StatusCode::NOT_FOUND, "unknown plugin").into_response(),
        |lines| (StatusCode::OK, lines.join("\n")).into_response(),
    )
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
    let ip = if let Ok(ip) = body.address.parse::<IpAddr>() {
        ip
    } else {
        tokio::net::lookup_host((body.address.as_str(), 0))
            .await
            .ok()
            .and_then(|mut addrs| addrs.next())
            .map(|addr| addr.ip())
            .ok_or_else(|| {
                json_error(
                    StatusCode::BAD_REQUEST,
                    "Invalid IP address.",
                    "/v4/routeplanner/free/address",
                )
            })?
    };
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
    let plugin_path = format!("/{subpath}");
    let error_path = format!("/v4/plugins/{plugin}/{subpath}");
    forward_to_plugin(
        &state,
        &plugin,
        req,
        plugin_path,
        HashMap::new(),
        &error_path,
        false,
    )
    .await
}

async fn plugin_root_http(State(state): State<Arc<AppState>>, req: Request) -> Response {
    let method = req.method().as_str().to_ascii_uppercase();
    let path = req.uri().path().to_string();
    match state.plugin_host.resolve_http_route(&method, &path) {
        PluginRouteResolution::Match {
            plugin,
            params,
            streaming,
        } => {
            let error_path = path.clone();
            forward_to_plugin(&state, &plugin, req, path, params, &error_path, streaming).await
        }
        PluginRouteResolution::MethodNotAllowed { allow } => {
            let mut response =
                json_error(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed.", &path)
                    .into_response();
            if let Ok(value) = HeaderValue::from_str(&allow.join(", ")) {
                response
                    .headers_mut()
                    .insert(axum::http::header::ALLOW, value);
            }
            response
        }
        PluginRouteResolution::NotFound => {
            json_error(StatusCode::NOT_FOUND, "Route not found.", &path).into_response()
        }
    }
}

async fn forward_to_plugin(
    state: &AppState,
    plugin: &str,
    req: Request,
    path: String,
    params: HashMap<String, String>,
    error_path: &str,
    streaming: bool,
) -> Response {
    let method = req.method().to_string();
    let query = req.uri().query().unwrap_or("").to_string();
    let mut headers = HashMap::new();
    for (name, value) in req.headers() {
        if let Ok(value) = value.to_str() {
            headers.insert(name.to_string(), value.to_string());
        }
    }
    let body: Bytes = axum::body::to_bytes(req.into_body(), 10 * 1024 * 1024)
        .await
        .unwrap_or_default();

    let plugin_req = PluginHttpRequest {
        method,
        path,
        query,
        headers,
        body: body.to_vec(),
        params,
        stream_id: String::new(),
    };

    if streaming {
        return match state
            .plugin_host
            .handle_http_stream(plugin, plugin_req)
            .await
        {
            Some(Ok(stream)) => plugin_http_stream_response(stream),
            Some(Err(error)) => {
                json_error(StatusCode::BAD_GATEWAY, &error.to_string(), error_path).into_response()
            }
            None => {
                json_error(StatusCode::NOT_FOUND, "Plugin not found.", error_path).into_response()
            }
        };
    }

    match state.plugin_host.handle_http(plugin, plugin_req).await {
        Some(Ok(resp)) => plugin_http_response(resp),
        Some(Err(error)) => {
            json_error(StatusCode::BAD_GATEWAY, &error.to_string(), error_path).into_response()
        }
        None => json_error(StatusCode::NOT_FOUND, "Plugin not found.", error_path).into_response(),
    }
}

fn plugin_status_code(code: u32) -> StatusCode {
    u16::try_from(code)
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::OK)
}

fn apply_plugin_headers(response: &mut Response, headers: HashMap<String, String>) {
    for (name, value) in headers {
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) else {
            continue;
        };
        response.headers_mut().append(name, value);
    }
}

fn plugin_http_response(resp: cantus_plugin_api::proto::HttpResponse) -> Response {
    let status = plugin_status_code(resp.status);
    let mut response = Response::new(Body::from(resp.body));
    *response.status_mut() = status;
    apply_plugin_headers(&mut response, resp.headers);
    response
}

fn plugin_http_stream_response(stream: PluginHttpStream) -> Response {
    let PluginHttpStream {
        status,
        headers,
        chunks,
        cancel,
    } = stream;
    let body_stream =
        futures_util::stream::unfold((chunks, cancel), |(mut chunks, cancel)| async move {
            chunks.recv().await.map(|item| {
                let chunk = item.map(Bytes::from).map_err(std::io::Error::other);
                (chunk, (chunks, cancel))
            })
        });
    let mut response = Response::new(Body::from_stream(body_stream));
    *response.status_mut() = plugin_status_code(status);
    apply_plugin_headers(&mut response, headers);
    response
}

fn append_plugin_metrics(out: &mut String, statuses: &[PluginRuntimeStatus]) {
    out.push_str(
        "# HELP cantus_plugin_up Whether the plugin process is available (1) or quarantined (0).\n\
         # TYPE cantus_plugin_up gauge\n\
         # HELP cantus_plugin_restarts_total Number of plugin restarts.\n\
         # TYPE cantus_plugin_restarts_total counter\n\
         # HELP cantus_plugin_rpc_errors_total Number of failed plugin RPC calls.\n\
         # TYPE cantus_plugin_rpc_errors_total counter\n",
    );
    for status in statuses {
        let plugin = escape_label(&status.name);
        let up = u8::from(!matches!(
            status.state.as_str(),
            "quarantined" | "unavailable" | "stopped"
        ));
        let _ = writeln!(out, "cantus_plugin_up{{plugin=\"{plugin}\"}} {up}");
        let _ = writeln!(
            out,
            "cantus_plugin_restarts_total{{plugin=\"{plugin}\"}} {}",
            status.restarts
        );
        let _ = writeln!(
            out,
            "cantus_plugin_rpc_errors_total{{plugin=\"{plugin}\"}} {}",
            status.rpc_errors
        );
    }
}

fn append_session_metrics(state: &AppState, out: &mut String) {
    let (sessions, pending_events, event_drops, events_sent) = {
        let sessions = state.sessions.read();
        let mut pending_events = 0u64;
        let mut event_drops = 0u64;
        let mut events_sent = 0u64;
        for session in sessions.values() {
            let session = session.lock();
            pending_events += u64::try_from(session.pending_events.lock().len()).unwrap_or(0);
            event_drops += session.pending_drops.load(Ordering::Relaxed);
            events_sent += session.events_sent.load(Ordering::Relaxed);
        }
        (sessions.len(), pending_events, event_drops, events_sent)
    };
    let _ = writeln!(
        out,
        "# HELP lavalink_sessions_total Number of active and resumable sessions\n\
         # TYPE lavalink_sessions_total gauge\n\
         lavalink_sessions_total {sessions}\n\
         # HELP lavalink_session_pending_events Buffered events waiting for a resuming session\n\
         # TYPE lavalink_session_pending_events gauge\n\
         lavalink_session_pending_events {pending_events}\n\
         # HELP lavalink_events_sent_total Events queued for delivery to sessions\n\
         # TYPE lavalink_events_sent_total counter\n\
         lavalink_events_sent_total {events_sent}\n\
         # HELP lavalink_session_event_drops_total Resume events dropped because the replay buffer was full\n\
         # TYPE lavalink_session_event_drops_total counter\n\
         lavalink_session_event_drops_total {event_drops}"
    );
}

async fn get_metrics(State(state): State<Arc<AppState>>) -> String {
    let st = state.collect_stats(false);
    let mut out = format!(
        "# HELP lavalink_players_total Total number of players connected.\n\
         # TYPE lavalink_players_total gauge\n\
         lavalink_players_total {}\n\
         # HELP lavalink_playing_players_total Number of players currently playing audio.\n\
         # TYPE lavalink_playing_players_total gauge\n\
         lavalink_playing_players_total {}\n\
         # HELP lavalink_uptime_milliseconds Uptime of the node in milliseconds.\n\
         # TYPE lavalink_uptime_milliseconds gauge\n\
         lavalink_uptime_milliseconds {}\n\
         # HELP lavalink_memory_free_bytes Memory statistics in bytes. (Free)\n\
         # TYPE lavalink_memory_free_bytes gauge\n\
         lavalink_memory_free_bytes {}\n\
         # HELP lavalink_memory_used_bytes Memory statistics in bytes. (Used)\n\
         # TYPE lavalink_memory_used_bytes gauge\n\
         lavalink_memory_used_bytes {}\n\
         # HELP lavalink_memory_allocated_bytes Memory statistics in bytes. (Allocated)\n\
         # TYPE lavalink_memory_allocated_bytes gauge\n\
         lavalink_memory_allocated_bytes {}\n\
         # HELP lavalink_memory_reservable_bytes Memory statistics in bytes. (Reservable)\n\
         # TYPE lavalink_memory_reservable_bytes gauge\n\
         lavalink_memory_reservable_bytes {}\n\
         # HELP lavalink_cpu_cores CPU statistics. (Cores)\n\
         # TYPE lavalink_cpu_cores gauge\n\
         lavalink_cpu_cores {}\n\
         # HELP lavalink_cpu_system_load_percentage CPU statistics. (System Load)\n\
         # TYPE lavalink_cpu_system_load_percentage gauge\n\
         lavalink_cpu_system_load_percentage {}\n\
         # HELP lavalink_cpu_lavalink_load_percentage CPU statistics. (LL Load)\n\
         # TYPE lavalink_cpu_lavalink_load_percentage gauge\n\
         lavalink_cpu_lavalink_load_percentage {}\n",
        st.players,
        st.playing_players,
        st.uptime,
        st.memory.free,
        st.memory.used,
        st.memory.allocated,
        st.memory.reservable,
        st.cpu.cores,
        st.cpu.system_load,
        st.cpu.lavalink_load,
    );

    append_plugin_metrics(&mut out, &state.plugin_host.status());

    append_session_metrics(&state, &mut out);

    out.push_str(
        "# HELP lavalink_tracks_played_total Total number of tracks played by source\n\
         # TYPE lavalink_tracks_played_total counter\n",
    );
    let mut played = state.metrics.tracks_played();
    played.sort_by(|a, b| a.0.cmp(&b.0));
    for ((source, guild_id), value) in played {
        let _ = writeln!(
            out,
            "lavalink_tracks_played_total{{guild_id=\"{}\",source=\"{}\"}} {}",
            escape_label(&guild_id),
            escape_label(&source),
            value
        );
    }

    out.push_str(
        "# HELP lavalink_item_load_results_total Total number of audio item load results by source and result type\n\
         # TYPE lavalink_item_load_results_total counter\n",
    );
    let mut load_results = state.metrics.load_results();
    load_results.sort_by(|a, b| a.0.cmp(&b.0));
    for ((source, result), value) in load_results {
        let _ = writeln!(
            out,
            "lavalink_item_load_results_total{{result=\"{}\",source=\"{}\"}} {}",
            escape_label(&result),
            escape_label(&source),
            value
        );
    }
    out
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compat_plugins_are_added_once() {
        let plugins = with_compat_plugins(
            vec![PluginInfo {
                name: "lavasrc-plugin".into(),
                version: "9.9.9".into(),
            }],
            true,
            true,
        );
        let names: Vec<&str> = plugins.iter().map(|plugin| plugin.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["lavasrc-plugin", "lavalyrics-plugin", "lavasearch-plugin"]
        );
        assert_eq!(plugins[0].version, "9.9.9");
    }

    #[test]
    fn disabled_compat_plugins_are_not_advertised() {
        let plugins = with_compat_plugins(vec![], false, false);
        let names: Vec<&str> = plugins.iter().map(|plugin| plugin.name.as_str()).collect();
        assert_eq!(names, vec!["lavasrc-plugin"]);

        let plugins = with_compat_plugins(vec![], false, true);
        let names: Vec<&str> = plugins.iter().map(|plugin| plugin.name.as_str()).collect();
        assert_eq!(names, vec!["lavasrc-plugin", "lavalyrics-plugin"]);

        let plugins = with_compat_plugins(vec![], true, false);
        let names: Vec<&str> = plugins.iter().map(|plugin| plugin.name.as_str()).collect();
        assert_eq!(names, vec!["lavasrc-plugin", "lavasearch-plugin"]);
    }
}
