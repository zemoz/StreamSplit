//! Web dashboard: axum HTTP + WebSocket, password-gated, HTTPS with a
//! self-signed fallback. Assets embedded in the binary.

use crate::auth::{self, Lockout, Sessions};
use crate::config::OutputConfig;
use crate::engine::Engine;
use crate::presets::PRESETS;
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use axum_server::accept::Accept;
use rust_embed::RustEmbed;
use serde::Deserialize;
use serde_json::json;
use std::future::{Future, Ready};
use std::io;
use std::net::SocketAddr;
use std::path::{Path as FsPath, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};

/// Idle timeout: drop a connection with no read/write progress,
/// closing slow-loris holds.
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

/// Cap on concurrent dashboard connections; over-cap ones close at
/// accept time, no queuing.
const MAX_CONNECTIONS: usize = 100;

#[derive(RustEmbed)]
#[folder = "assets/"]
struct Assets;

#[derive(Clone)]
struct AppState {
    engine: Arc<Engine>,
    sessions: Arc<Sessions>,
    /// Per-IP brute-force lockout shared by `/api/login` and `/api/setup`.
    lockout: Arc<Lockout>,
    /// One-time console token `POST /api/setup` must present; set at boot when
    /// no password exists, `None` once configured (setup then 409s).
    setup_token: Option<Arc<str>>,
    secure_cookie: bool,
}

struct ApiError {
    status: StatusCode,
    msg: String,
}

impl ApiError {
    fn new(status: StatusCode, msg: impl Into<String>) -> Self {
        Self {
            status,
            msg: msg.into(),
        }
    }
    fn unauthorized() -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "authentication required")
    }
    fn bad(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, msg)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.msg }))).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        ApiError::new(StatusCode::BAD_REQUEST, format!("{e:#}"))
    }
}

type ApiResult = std::result::Result<Response, ApiError>;

fn require_auth(state: &AppState, headers: &HeaderMap) -> std::result::Result<(), ApiError> {
    match auth::token_from_headers(headers) {
        Some(t) if state.sessions.is_valid(&t) => Ok(()),
        _ => Err(ApiError::unauthorized()),
    }
}

pub async fn serve(
    engine: Arc<Engine>,
    config_dir: PathBuf,
    setup_token: Option<String>,
) -> Result<()> {
    let (bind, port, tls, cert, key) = engine.with_config(|c| {
        (
            c.server.bind.clone(),
            c.server.port,
            c.server.tls,
            c.server.tls_cert.clone(),
            c.server.tls_key.clone(),
        )
    });
    let addr: SocketAddr = format!("{bind}:{port}").parse()?;
    let state = AppState {
        engine,
        sessions: Arc::new(Sessions::new()),
        lockout: Arc::new(Lockout::new()),
        setup_token: setup_token.map(Arc::from),
        secure_cookie: tls,
    };
    let app = router(state);

    // One acceptor enforces the idle timeout + concurrency cap. On the TLS path
    // it's the inner acceptor, so both cover the raw TCP (rustls handshake too).
    let acceptor = LimitAcceptor::new();

    // `ConnectInfo::<SocketAddr>` gives login/setup the peer IP; both paths must
    // install it so the extractor never fails.
    if tls {
        let (cert_pem, key_pem) = load_tls(&cert, &key, &config_dir)?;
        let rustls = axum_server::tls_rustls::RustlsConfig::from_pem(cert_pem, key_pem).await?;
        tracing::info!("dashboard listening on https://{addr}");
        axum_server::bind_rustls(addr, rustls)
            .map(|r| r.acceptor(acceptor))
            .serve(app.into_make_service_with_connect_info::<SocketAddr>())
            .await?;
    } else {
        tracing::info!("dashboard listening on http://{addr} (no TLS)");
        axum_server::bind(addr)
            .acceptor(acceptor)
            .serve(app.into_make_service_with_connect_info::<SocketAddr>())
            .await?;
    }
    Ok(())
}

/// `axum_server` acceptor: caps concurrency and wraps each stream in a
/// [`TimeoutStream`]. Over-cap connections are refused at accept time.
#[derive(Clone)]
struct LimitAcceptor {
    limit: Arc<Semaphore>,
    idle_timeout: Duration,
}

impl LimitAcceptor {
    fn new() -> Self {
        Self {
            limit: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
            idle_timeout: IDLE_TIMEOUT,
        }
    }
}

impl<I, S> Accept<I, S> for LimitAcceptor
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Send + 'static,
{
    type Stream = TimeoutStream<I>;
    type Service = S;
    type Future = Ready<io::Result<(Self::Stream, Self::Service)>>;

    fn accept(&self, stream: I, service: S) -> Self::Future {
        match Arc::clone(&self.limit).try_acquire_owned() {
            Ok(permit) => std::future::ready(Ok((
                TimeoutStream::new(stream, self.idle_timeout, permit),
                service,
            ))),
            Err(_) => std::future::ready(Err(io::Error::other("dashboard connection cap reached"))),
        }
    }
}

/// Stream with an idle deadline: with no read/write progress within
/// `idle_timeout`, reads fail `TimedOut`. Writes reset the timer too, so a
/// server-driven WebSocket with a quiet client stays alive. Holds the permit
/// for the connection's lifetime.
struct TimeoutStream<S> {
    inner: S,
    idle_timeout: Duration,
    sleep: Pin<Box<Sleep>>,
    _permit: OwnedSemaphorePermit,
}

impl<S> TimeoutStream<S> {
    fn new(inner: S, idle_timeout: Duration, permit: OwnedSemaphorePermit) -> Self {
        Self {
            inner,
            idle_timeout,
            sleep: Box::pin(tokio::time::sleep(idle_timeout)),
            _permit: permit,
        }
    }

    /// Re-arm the idle deadline after any I/O progress.
    fn touch(&mut self) {
        let deadline = Instant::now() + self.idle_timeout;
        self.sleep.as_mut().reset(deadline);
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for TimeoutStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(r) => {
                this.touch();
                Poll::Ready(r)
            }
            Poll::Pending => match this.sleep.as_mut().poll(cx) {
                Poll::Ready(()) => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "dashboard idle read timeout",
                ))),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for TimeoutStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(_)) = r {
            this.touch();
        }
        r
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/session", get(session_info))
        .route("/api/setup", post(setup))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/api/state", get(get_state))
        .route("/api/outputs", post(create_output))
        .route(
            "/api/outputs/{id}",
            put(update_output).delete(delete_output),
        )
        .route("/api/outputs/{id}/toggle", post(toggle_output))
        .route("/api/ingest", put(update_ingest))
        .route("/ws", get(ws_handler))
        .route("/assets/{*path}", get(asset))
        // Hardening headers on every response (Finding 6); HSTS gated on
        // `secure_cookie` (the `server.tls` flag).
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            security_headers,
        ))
        .with_state(state)
}

/// Hardening headers on every response. Static values; only HSTS varies (TLS
/// only, since HSTS over plain HTTP is inert).
async fn security_headers(
    State(state): State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use axum::http::HeaderValue;
    let mut resp = next.run(req).await;
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'",
        ),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    if state.secure_cookie {
        h.insert(
            header::STRICT_TRANSPORT_SECURITY,
            HeaderValue::from_static("max-age=31536000"),
        );
    }
    resp
}

fn load_tls(cert: &str, key: &str, dir: &FsPath) -> Result<(Vec<u8>, Vec<u8>)> {
    if !cert.is_empty() && !key.is_empty() {
        let c = std::fs::read(cert)?;
        let k = std::fs::read(key)?;
        return Ok((c, k));
    }
    let cert_file = dir.join("selfsigned.crt");
    let key_file = dir.join("selfsigned.key");
    if cert_file.exists() && key_file.exists() {
        return Ok((std::fs::read(&cert_file)?, std::fs::read(&key_file)?));
    }
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
    let cert_pem = certified.cert.pem();
    let key_pem = certified.key_pair.serialize_pem();
    std::fs::write(&cert_file, &cert_pem)?;
    std::fs::write(&key_file, &key_pem)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_file, std::fs::Permissions::from_mode(0o600)).ok();
    }
    tracing::warn!(
        "using self-signed dashboard certificate at {}",
        cert_file.display()
    );
    Ok((cert_pem.into_bytes(), key_pem.into_bytes()))
}

async fn index() -> Response {
    serve_asset("index.html")
}

async fn asset(Path(path): Path<String>) -> Response {
    serve_asset(&path)
}

fn serve_asset(path: &str) -> Response {
    match Assets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            ([(header::CONTENT_TYPE, mime.to_string())], content.data).into_response()
        }
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

async fn session_info(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let authenticated = require_auth(&state, &headers).is_ok();
    Json(json!({
        "authenticated": authenticated,
        "needs_setup": !state.engine.has_password(),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct PasswordReq {
    password: String,
}

#[derive(Deserialize)]
struct SetupReq {
    /// One-time boot token; missing deserializes to "" which never matches.
    #[serde(default)]
    token: String,
    password: String,
}

async fn setup(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Json(req): Json<SetupReq>,
) -> ApiResult {
    let ip = peer.ip();
    if let Some(retry_after) = state.lockout.retry_after(ip) {
        return Ok(too_many(retry_after));
    }
    if state.engine.has_password() {
        return Err(ApiError::new(StatusCode::CONFLICT, "already configured"));
    }
    // Gate on the setup token before any password work; wrong/missing counts
    // against the same lockout. Constant-time compare (CWE-208).
    let valid = state
        .setup_token
        .as_deref()
        .is_some_and(|expected| expected.as_bytes().ct_eq(req.token.as_bytes()).into());
    if !valid {
        state.lockout.record_failure(ip);
        return Err(ApiError::new(
            StatusCode::UNAUTHORIZED,
            "invalid setup token",
        ));
    }
    if req.password.len() < 8 {
        return Err(ApiError::bad("password must be at least 8 characters"));
    }
    let hash = auth::hash_password(&req.password)?;
    state.engine.set_password(hash);
    state.lockout.record_success(ip);
    let token = state.sessions.create();
    Ok(ok_with_cookie(&token, state.secure_cookie))
}

async fn login(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Json(req): Json<PasswordReq>,
) -> ApiResult {
    let ip = peer.ip();
    if let Some(retry_after) = state.lockout.retry_after(ip) {
        return Ok(too_many(retry_after));
    }
    if !state.engine.has_password() {
        return Err(ApiError::bad("not set up yet"));
    }
    if auth::verify_password(&state.engine.password_hash(), &req.password) {
        state.lockout.record_success(ip);
        let token = state.sessions.create();
        Ok(ok_with_cookie(&token, state.secure_cookie))
    } else {
        state.lockout.record_failure(ip);
        Err(ApiError::new(StatusCode::UNAUTHORIZED, "invalid password"))
    }
}

/// `429` with `Retry-After` (seconds). Body must not reveal password closeness.
fn too_many(retry_after: u64) -> Response {
    let mut resp = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({ "error": "too many attempts, try again later" })),
    )
        .into_response();
    if let Ok(val) = axum::http::HeaderValue::from_str(&retry_after.to_string()) {
        resp.headers_mut().insert(header::RETRY_AFTER, val);
    }
    resp
}

async fn logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(t) = auth::token_from_headers(&headers) {
        state.sessions.revoke(&t);
    }
    let mut resp = Json(json!({ "ok": true })).into_response();
    set_cookie_header(&mut resp, auth::clear_cookie(state.secure_cookie));
    resp
}

fn ok_with_cookie(token: &str, secure: bool) -> Response {
    let mut resp = Json(json!({ "ok": true })).into_response();
    set_cookie_header(&mut resp, auth::set_cookie(token, secure));
    resp
}

fn set_cookie_header(resp: &mut Response, cookie: String) {
    if let Ok(val) = axum::http::HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
}

async fn get_state(State(state): State<AppState>, headers: HeaderMap) -> ApiResult {
    require_auth(&state, &headers)?;
    let engine = &state.engine;
    let ingest = engine.with_config(|c| {
        json!({
            "app": c.ingest.app,
            "port": c.ingest.port,
            "key": c.ingest.key,
            "allowlist_enabled": c.ingest.allowlist_enabled,
            "allowlist": c.ingest.allowlist,
        })
    });
    let status = engine.status_snapshot();
    Ok(Json(json!({
        "ingest": ingest,
        "presets": PRESETS,
        "status": status,
    }))
    .into_response())
}

#[derive(Deserialize)]
struct CreateOutputReq {
    name: String,
    url: String,
    #[serde(default)]
    key: String,
    #[serde(default)]
    preset: Option<String>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_true() -> bool {
    true
}

async fn create_output(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateOutputReq>,
) -> ApiResult {
    require_auth(&state, &headers)?;
    if req.name.trim().is_empty() {
        return Err(ApiError::bad("name is required"));
    }
    if req.url.trim().is_empty() {
        return Err(ApiError::bad("URL is required"));
    }
    let cfg = OutputConfig {
        id: crate::config::random_token(6),
        name: req.name.trim().to_string(),
        url: req.url.trim().to_string(),
        key: req.key,
        enabled: req.enabled,
        preset: req.preset.unwrap_or_else(|| "custom".to_string()),
    };
    state.engine.add_output(cfg)?;
    Ok(Json(json!({ "ok": true })).into_response())
}

#[derive(Deserialize)]
struct UpdateOutputReq {
    name: Option<String>,
    url: Option<String>,
    key: Option<String>,
    enabled: Option<bool>,
}

async fn update_output(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<UpdateOutputReq>,
) -> ApiResult {
    require_auth(&state, &headers)?;
    state
        .engine
        .update_output(&id, req.name, req.url, req.key, req.enabled)?;
    Ok(Json(json!({ "ok": true })).into_response())
}

async fn delete_output(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> ApiResult {
    require_auth(&state, &headers)?;
    state.engine.remove_output(&id)?;
    Ok(Json(json!({ "ok": true })).into_response())
}

#[derive(Deserialize)]
struct ToggleReq {
    enabled: bool,
}

async fn toggle_output(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<ToggleReq>,
) -> ApiResult {
    require_auth(&state, &headers)?;
    state.engine.set_enabled(&id, req.enabled)?;
    Ok(Json(json!({ "ok": true })).into_response())
}

#[derive(Deserialize)]
struct IngestReq {
    app: Option<String>,
    #[serde(default)]
    regenerate_key: bool,
    allowlist_enabled: Option<bool>,
    allowlist: Option<Vec<String>>,
}

async fn update_ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<IngestReq>,
) -> ApiResult {
    require_auth(&state, &headers)?;
    state.engine.update_ingest(
        req.app,
        req.regenerate_key,
        req.allowlist_enabled,
        req.allowlist,
    );
    Ok(Json(json!({ "ok": true })).into_response())
}

async fn ws_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if require_auth(&state, &headers).is_err() {
        return (StatusCode::UNAUTHORIZED, "authentication required").into_response();
    }
    ws.on_upgrade(move |socket| ws_loop(socket, state))
}

async fn ws_loop(mut socket: WebSocket, state: AppState) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let snap = state.engine.status_snapshot();
                let txt = serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into());
                if socket.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::engine::Engine;
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use bytes::Bytes;
    use serde_json::{json, Value};
    use tempfile::TempDir;
    use tower::ServiceExt; // for `oneshot`

    /// Setup token baked into `test_state`.
    const SETUP_TOKEN: &str = "test-setup-token";

    fn test_state() -> (AppState, TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("streamsplit.toml");
        let mut cfg = Config::default();
        cfg.ingest.key = "ingest-secret".into();
        let engine = Engine::new(cfg, path);
        let state = AppState {
            engine,
            sessions: Arc::new(Sessions::new()),
            lockout: Arc::new(Lockout::new()),
            setup_token: Some(Arc::from(SETUP_TOKEN)),
            secure_cookie: false,
        };
        (state, dir)
    }

    /// A distinct loopback peer address, so lockout tests don't cross-talk.
    fn test_peer(n: u8) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, n], 40000 + n as u16))
    }

    /// Attach a `ConnectInfo` peer to a request (the make-service does this in
    /// production; a bare `oneshot` router doesn't).
    fn with_peer(mut req: Request<Body>, peer: SocketAddr) -> Request<Body> {
        req.extensions_mut().insert(ConnectInfo(peer));
        req
    }

    /// Mint a valid session and return the matching `Cookie` header value.
    fn auth_cookie(state: &AppState) -> String {
        format!("{}={}", auth::COOKIE, state.sessions.create())
    }

    async fn call(state: &AppState, mut req: Request<Body>) -> (StatusCode, HeaderMap, Bytes) {
        // Handlers with `ConnectInfo<SocketAddr>` need a peer in the extensions;
        // default one in if the test didn't set it.
        if req.extensions().get::<ConnectInfo<SocketAddr>>().is_none() {
            req.extensions_mut().insert(ConnectInfo(test_peer(1)));
        }
        let resp = router(state.clone()).oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, headers, body)
    }

    fn get(uri: &str, cookie: Option<&str>) -> Request<Body> {
        let mut b = Request::builder().method("GET").uri(uri);
        if let Some(c) = cookie {
            b = b.header(header::COOKIE, c);
        }
        b.body(Body::empty()).unwrap()
    }

    fn body_req(method: &str, uri: &str, cookie: Option<&str>, json_body: &Value) -> Request<Body> {
        let mut b = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(c) = cookie {
            b = b.header(header::COOKIE, c);
        }
        b.body(Body::from(serde_json::to_vec(json_body).unwrap()))
            .unwrap()
    }

    fn as_json(body: &Bytes) -> Value {
        serde_json::from_slice(body).unwrap()
    }

    #[tokio::test]
    async fn session_info_before_setup() {
        let (state, _d) = test_state();
        let (status, _h, body) = call(&state, get("/api/session", None)).await;
        assert_eq!(status, StatusCode::OK);
        let v = as_json(&body);
        assert_eq!(v["authenticated"], json!(false));
        assert_eq!(v["needs_setup"], json!(true));
    }

    #[tokio::test]
    async fn setup_rejects_short_password() {
        let (state, _d) = test_state();
        let (status, _h, body) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "short"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(as_json(&body)["error"]
            .as_str()
            .unwrap()
            .contains("8 characters"));
    }

    #[tokio::test]
    async fn setup_then_session_authenticated_then_conflict() {
        let (state, _d) = test_state();
        // setup issues a session cookie
        let (status, headers, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "averylongpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let set_cookie = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        assert!(set_cookie.starts_with(&format!("{}=", auth::COOKIE)));
        assert!(!set_cookie.contains("Secure")); // secure_cookie=false in tests

        // issued cookie => authenticated, setup done
        let cookie = set_cookie.split(';').next().unwrap().to_string();
        let (_s, _h, body) = call(&state, get("/api/session", Some(&cookie))).await;
        let v = as_json(&body);
        assert_eq!(v["authenticated"], json!(true));
        assert_eq!(v["needs_setup"], json!(false));

        // setup again => conflict
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "anotherlongpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn setup_rejects_wrong_and_missing_token() {
        let (state, _d) = test_state();

        // wrong token rejected, no password set
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": "wrong", "password": "averylongpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(!state.engine.has_password(), "wrong token must not set up");

        // missing token rejected too
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"password": "averylongpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            !state.engine.has_password(),
            "missing token must not set up"
        );

        // correct token succeeds
        let (status, headers, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "averylongpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(state.engine.has_password());
        assert!(headers.contains_key(header::SET_COOKIE));
    }

    #[tokio::test]
    async fn setup_wrong_token_locks_out_the_ip() {
        let (state, _d) = test_state();
        let peer = test_peer(30);

        // five wrong attempts => 401 each
        for _ in 0..5 {
            let req = with_peer(
                body_req(
                    "POST",
                    "/api/setup",
                    None,
                    &json!({"token": "wrong", "password": "averylongpassword"}),
                ),
                peer,
            );
            let (status, _h, _b) = call(&state, req).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }

        // sixth is locked out even with the CORRECT token (no leak)
        let req = with_peer(
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "averylongpassword"}),
            ),
            peer,
        );
        let (status, headers, body) = call(&state, req).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(header::RETRY_AFTER));
        assert!(as_json(&body)["error"]
            .as_str()
            .unwrap()
            .contains("too many"));
        assert!(!state.engine.has_password(), "lockout blocks the setup");

        // different IP unaffected
        let req = with_peer(
            body_req(
                "POST",
                "/api/setup",
                None,
                &json!({"token": SETUP_TOKEN, "password": "averylongpassword"}),
            ),
            test_peer(31),
        );
        let (status, _h, _b) = call(&state, req).await;
        assert_eq!(status, StatusCode::OK);
        assert!(state.engine.has_password());
    }

    #[tokio::test]
    async fn login_flow_and_failures() {
        let (state, _d) = test_state();
        // not set up => bad request
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "whatever1"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // configure a password
        state
            .engine
            .set_password(auth::hash_password("correctpassword").unwrap());

        // Wrong password => 401.
        let (status, _h, _b) = call(
            &state,
            body_req("POST", "/api/login", None, &json!({"password": "nope"})),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        // Right password => 200 + cookie.
        let (status, headers, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "correctpassword"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers.contains_key(header::SET_COOKIE));
    }

    #[tokio::test]
    async fn login_locks_out_after_five_failures() {
        let (state, _d) = test_state();
        state
            .engine
            .set_password(auth::hash_password("correctpassword").unwrap());
        let peer = test_peer(20);

        // five wrong => 401 each
        for _ in 0..5 {
            let req = with_peer(
                body_req("POST", "/api/login", None, &json!({"password": "nope"})),
                peer,
            );
            let (status, _h, _b) = call(&state, req).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }

        // sixth is locked out even with the CORRECT password (no leak)
        let req = with_peer(
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "correctpassword"}),
            ),
            peer,
        );
        let (status, headers, body) = call(&state, req).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        let retry_after: u64 = headers
            .get(header::RETRY_AFTER)
            .expect("Retry-After present")
            .to_str()
            .unwrap()
            .parse()
            .expect("Retry-After is an integer number of seconds");
        assert!(
            retry_after > 0 && retry_after <= 15 * 60,
            "sensible Retry-After: {retry_after}"
        );
        assert!(as_json(&body)["error"]
            .as_str()
            .unwrap()
            .contains("too many"));
    }

    #[tokio::test]
    async fn successful_login_resets_the_lockout_counter() {
        let (state, _d) = test_state();
        state
            .engine
            .set_password(auth::hash_password("correctpassword").unwrap());
        let peer = test_peer(21);

        // four failures, one shy of threshold
        for _ in 0..4 {
            let req = with_peer(
                body_req("POST", "/api/login", None, &json!({"password": "nope"})),
                peer,
            );
            let (status, _h, _b) = call(&state, req).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }

        // correct login clears the counter
        let req = with_peer(
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "correctpassword"}),
            ),
            peer,
        );
        let (status, _h, _b) = call(&state, req).await;
        assert_eq!(status, StatusCode::OK);

        // four more don't lock (counter reset)
        for _ in 0..4 {
            let req = with_peer(
                body_req("POST", "/api/login", None, &json!({"password": "nope"})),
                peer,
            );
            let (status, _h, _b) = call(&state, req).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn login_lockout_is_scoped_per_ip() {
        let (state, _d) = test_state();
        state
            .engine
            .set_password(auth::hash_password("correctpassword").unwrap());
        let attacker = test_peer(22);

        for _ in 0..5 {
            let req = with_peer(
                body_req("POST", "/api/login", None, &json!({"password": "nope"})),
                attacker,
            );
            call(&state, req).await;
        }
        // attacker IP locked out
        let req = with_peer(
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "correctpassword"}),
            ),
            attacker,
        );
        let (status, _h, _b) = call(&state, req).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);

        // different IP can still log in
        let req = with_peer(
            body_req(
                "POST",
                "/api/login",
                None,
                &json!({"password": "correctpassword"}),
            ),
            test_peer(23),
        );
        let (status, _h, _b) = call(&state, req).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn logout_revokes_session_and_clears_cookie() {
        let (state, _d) = test_state();
        let token = state.sessions.create();
        let cookie = format!("{}={}", auth::COOKIE, token);
        let (status, headers, _b) = call(
            &state,
            body_req("POST", "/api/logout", Some(&cookie), &json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let cleared = headers.get(header::SET_COOKIE).unwrap().to_str().unwrap();
        assert!(cleared.contains("Max-Age=0"));
        assert!(!state.sessions.is_valid(&token), "token must be revoked");
    }

    #[tokio::test]
    async fn protected_routes_require_auth() {
        let (state, _d) = test_state();
        // Bodies are valid JSON so the request reaches `require_auth` (an
        // invalid body would 422 before auth).
        let cases: [(&str, &str, Value); 5] = [
            ("GET", "/api/state", json!(null)),
            (
                "POST",
                "/api/outputs",
                json!({"name": "n", "url": "rtmp://h/a"}),
            ),
            ("PUT", "/api/outputs/x", json!({"name": "n"})),
            ("POST", "/api/outputs/x/toggle", json!({"enabled": true})),
            ("PUT", "/api/ingest", json!({})),
        ];
        for (method, uri, body) in cases {
            let req = if method == "GET" {
                get(uri, None)
            } else {
                body_req(method, uri, None, &body)
            };
            let (status, _h, _b) = call(&state, req).await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} must require auth"
            );
        }

        // DELETE has no body extractor: reaches auth directly
        let del = Request::builder()
            .method("DELETE")
            .uri("/api/outputs/x")
            .body(Body::empty())
            .unwrap();
        let (status, _h, _b) = call(&state, del).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "DELETE must require auth");
        // WS auth is covered by `websocket_*` below (a `oneshot` request has no
        // upgradable connection, so the upgrade extractor short-circuits first).
    }

    #[tokio::test]
    async fn get_state_returns_ingest_presets_and_status() {
        let (state, _d) = test_state();
        let cookie = auth_cookie(&state);
        let (status, _h, body) = call(&state, get("/api/state", Some(&cookie))).await;
        assert_eq!(status, StatusCode::OK);
        let v = as_json(&body);
        assert_eq!(v["ingest"]["key"], json!("ingest-secret"));
        assert_eq!(v["ingest"]["app"], json!("live"));
        assert!(v["presets"].is_array());
        assert!(v["status"]["outputs"].is_array());
        assert_eq!(v["status"]["ingest"]["live"], json!(false));
    }

    #[tokio::test]
    async fn output_crud_lifecycle() {
        let (state, _d) = test_state();
        let cookie = auth_cookie(&state);

        // missing name/url rejected
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/outputs",
                Some(&cookie),
                &json!({"name": "", "url": "rtmp://h/a"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/outputs",
                Some(&cookie),
                &json!({"name": "n", "url": "  "}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // invalid URL rejected
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/outputs",
                Some(&cookie),
                &json!({"name": "n", "url": "http://nope"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // create a valid output
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                "/api/outputs",
                Some(&cookie),
                &json!({"name": "YouTube", "url": "rtmps://a.youtube.com:443/live2", "key": "k", "preset": "youtube"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // shows in state; capture id
        let (_s, _h, body) = call(&state, get("/api/state", Some(&cookie))).await;
        let v = as_json(&body);
        let outputs = v["status"]["outputs"].as_array().unwrap();
        assert_eq!(outputs.len(), 1);
        let id = outputs[0]["id"].as_str().unwrap().to_string();
        assert_eq!(outputs[0]["name"], json!("YouTube"));

        // Toggle it off.
        let (status, _h, _b) = call(
            &state,
            body_req(
                "POST",
                &format!("/api/outputs/{id}/toggle"),
                Some(&cookie),
                &json!({"enabled": false}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(!state.engine.with_config(|c| c.outputs[0].enabled));

        // Update its name.
        let (status, _h, _b) = call(
            &state,
            body_req(
                "PUT",
                &format!("/api/outputs/{id}"),
                Some(&cookie),
                &json!({"name": "YT Main"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            state.engine.with_config(|c| c.outputs[0].name.clone()),
            "YT Main"
        );

        // Delete it.
        let del = Request::builder()
            .method("DELETE")
            .uri(format!("/api/outputs/{id}"))
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .unwrap();
        let (status, _h, _b) = call(&state, del).await;
        assert_eq!(status, StatusCode::OK);
        assert!(state.engine.with_config(|c| c.outputs.is_empty()));

        // deleting again => 400
        let del = Request::builder()
            .method("DELETE")
            .uri(format!("/api/outputs/{id}"))
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .unwrap();
        let (status, _h, _b) = call(&state, del).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn update_ingest_regenerates_key_and_sets_allowlist() {
        let (state, _d) = test_state();
        let cookie = auth_cookie(&state);
        let before = state.engine.ingest_key();
        let (status, _h, _b) = call(
            &state,
            body_req(
                "PUT",
                "/api/ingest",
                Some(&cookie),
                &json!({"regenerate_key": true, "allowlist_enabled": true, "allowlist": ["10.0.0.0/8"]}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(state.engine.ingest_key(), before);
        let (enabled, list) = state
            .engine
            .with_config(|c| (c.ingest.allowlist_enabled, c.ingest.allowlist.clone()));
        assert!(enabled);
        assert_eq!(list, vec!["10.0.0.0/8".to_string()]);
    }

    #[tokio::test]
    async fn serves_embedded_assets_and_404s_unknown() {
        let (state, _d) = test_state();

        // Index page.
        let (status, headers, body) = call(&state, get("/", None)).await;
        assert_eq!(status, StatusCode::OK);
        let ct = headers.get(header::CONTENT_TYPE).unwrap().to_str().unwrap();
        assert!(ct.starts_with("text/html"));
        assert!(String::from_utf8_lossy(&body).contains("StreamSplit"));

        // CSS asset with the right MIME.
        let (status, headers, _b) = call(&state, get("/assets/styles.css", None)).await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/css"));

        // JS asset.
        let (status, headers, _b) = call(&state, get("/assets/app.js", None)).await;
        assert_eq!(status, StatusCode::OK);
        let ct = headers.get(header::CONTENT_TYPE).unwrap().to_str().unwrap();
        assert!(ct.contains("javascript"));

        // Unknown asset => 404.
        let (status, _h, _b) = call(&state, get("/assets/nope.txt", None)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    /// The three always-on hardening headers, exact values.
    fn assert_hardening_headers(headers: &HeaderMap) {
        assert_eq!(
            headers
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap()
                .to_str()
                .unwrap(),
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'"
        );
        assert_eq!(
            headers
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap()
                .to_str()
                .unwrap(),
            "nosniff"
        );
        assert_eq!(
            headers
                .get(header::REFERRER_POLICY)
                .unwrap()
                .to_str()
                .unwrap(),
            "no-referrer"
        );
    }

    #[tokio::test]
    async fn hardening_headers_on_index_asset_and_api() {
        let (state, _d) = test_state();
        let cookie = auth_cookie(&state);

        // Index (HTML).
        let (_s, headers, _b) = call(&state, get("/", None)).await;
        assert_hardening_headers(&headers);

        // Static asset.
        let (_s, headers, _b) = call(&state, get("/assets/styles.css", None)).await;
        assert_hardening_headers(&headers);

        // API response.
        let (_s, headers, _b) = call(&state, get("/api/state", Some(&cookie))).await;
        assert_hardening_headers(&headers);
    }

    #[tokio::test]
    async fn hsts_absent_without_tls_present_with_tls() {
        // secure_cookie=false (plain HTTP): no HSTS.
        let (state, _d) = test_state();
        let (_s, headers, _b) = call(&state, get("/", None)).await;
        assert!(
            !headers.contains_key(header::STRICT_TRANSPORT_SECURITY),
            "HSTS must be omitted on plain-HTTP deployments"
        );

        // secure_cookie=true (TLS): HSTS present with the exact max-age.
        let tls_state = AppState {
            secure_cookie: true,
            ..state.clone()
        };
        let (_s, headers, _b) = call(&tls_state, get("/", None)).await;
        assert_eq!(
            headers
                .get(header::STRICT_TRANSPORT_SECURITY)
                .unwrap()
                .to_str()
                .unwrap(),
            "max-age=31536000"
        );
    }

    #[test]
    fn load_tls_generates_and_reuses_self_signed() {
        let dir = tempfile::tempdir().unwrap();
        // first call generates cert/key
        let (cert1, key1) = load_tls("", "", dir.path()).unwrap();
        assert!(!cert1.is_empty() && !key1.is_empty());
        assert!(dir.path().join("selfsigned.crt").exists());
        assert!(dir.path().join("selfsigned.key").exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.path().join("selfsigned.key"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "private key must be owner-only");
        }

        // second call reuses cached files
        let (cert2, _key2) = load_tls("", "", dir.path()).unwrap();
        assert_eq!(cert1, cert2);
    }

    #[test]
    fn load_tls_uses_supplied_cert_and_key() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("my.crt");
        let key = dir.path().join("my.key");
        std::fs::write(&cert, b"CERTPEM").unwrap();
        std::fs::write(&key, b"KEYPEM").unwrap();
        let (c, k) = load_tls(cert.to_str().unwrap(), key.to_str().unwrap(), dir.path()).unwrap();
        assert_eq!(c, b"CERTPEM");
        assert_eq!(k, b"KEYPEM");
    }

    /// Idle peer trips the read timeout. `start_paused` advances tokio's clock
    /// past `IDLE_TIMEOUT` (instant, not 10s); `_b` stays open so the read pends.
    #[tokio::test(start_paused = true)]
    async fn timeout_stream_times_out_when_idle() {
        use tokio::io::AsyncReadExt as _;
        let (a, _b) = tokio::io::duplex(64);
        let sem = Arc::new(Semaphore::new(1));
        let permit = sem.try_acquire_owned().unwrap();
        let mut s = TimeoutStream::new(a, IDLE_TIMEOUT, permit);
        let mut buf = [0u8; 16];
        let err = s.read(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    /// Data delivered before the deadline passes straight through.
    #[tokio::test(start_paused = true)]
    async fn timeout_stream_passes_data_through() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let (a, mut b) = tokio::io::duplex(64);
        let sem = Arc::new(Semaphore::new(1));
        let permit = sem.try_acquire_owned().unwrap();
        let mut s = TimeoutStream::new(a, IDLE_TIMEOUT, permit);
        b.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 16];
        let n = s.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"ping");
    }

    /// The cap refuses the over-cap connection and recovers when one is dropped.
    #[tokio::test]
    async fn limit_acceptor_refuses_over_cap_and_recovers() {
        let acc = LimitAcceptor {
            limit: Arc::new(Semaphore::new(2)),
            idle_timeout: IDLE_TIMEOUT,
        };
        let (s1, _c1) = tokio::io::duplex(8);
        let (s2, _c2) = tokio::io::duplex(8);
        let (s3, _c3) = tokio::io::duplex(8);
        let (live, ()) = acc.accept(s1, ()).await.unwrap();
        let (_held, ()) = acc.accept(s2, ()).await.unwrap();
        // at cap: third accept refused
        assert!(acc.accept(s3, ()).await.is_err());
        // dropping one releases a permit
        drop(live);
        let (s4, _c4) = tokio::io::duplex(8);
        assert!(acc.accept(s4, ()).await.is_ok());
    }

    // WebSocket live-status: needs a real connection, not `oneshot`.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// Start the dashboard router on a real loopback port (plain HTTP).
    async fn start_server(state: AppState) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router(state)).await.unwrap();
        });
        addr
    }

    fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
        hay.windows(needle.len()).position(|w| w == needle)
    }

    /// Read an HTTP response head; return (status_code, bytes_after_headers).
    async fn read_http_head(s: &mut TcpStream) -> (u16, Vec<u8>) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = s.read(&mut tmp).await.unwrap();
            if n == 0 {
                return (0, buf);
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = find(&buf, b"\r\n\r\n") {
                let line =
                    String::from_utf8_lossy(&buf[..find(&buf, b"\r\n").unwrap()]).to_string();
                let code = line.split_whitespace().nth(1).unwrap().parse().unwrap();
                return (code, buf[pos + 4..].to_vec());
            }
        }
    }

    async fn ensure(s: &mut TcpStream, buf: &mut Vec<u8>, need: usize) {
        let mut tmp = [0u8; 1024];
        while buf.len() < need {
            let n = s.read(&mut tmp).await.unwrap();
            assert!(n > 0, "server closed before sending a full frame");
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    fn ws_handshake(path: &str, cookie: Option<&str>) -> String {
        let mut req = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
        );
        if let Some(c) = cookie {
            req.push_str(&format!("Cookie: {c}\r\n"));
        }
        req.push_str("\r\n");
        req
    }

    #[tokio::test]
    async fn websocket_rejects_unauthenticated_upgrade() {
        let (state, _d) = test_state();
        let addr = start_server(state).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(ws_handshake("/ws", None).as_bytes())
            .await
            .unwrap();
        let (code, _rest) = read_http_head(&mut s).await;
        assert_eq!(code, 401, "no cookie => not upgraded");
    }

    #[tokio::test]
    async fn websocket_streams_a_status_frame_when_authenticated() {
        let (state, _d) = test_state();
        let cookie = auth_cookie(&state);
        let addr = start_server(state).await;

        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(ws_handshake("/ws", Some(&cookie)).as_bytes())
            .await
            .unwrap();
        let (code, leftover) = read_http_head(&mut s).await;
        assert_eq!(code, 101, "valid cookie => 101 Switching Protocols");

        // First server text frame (unmasked). The ticker fires immediately.
        let mut buf = leftover;
        ensure(&mut s, &mut buf, 2).await;
        let opcode = buf[0] & 0x0f;
        assert_eq!(opcode, 0x1, "expected a text frame");
        let mut idx = 2;
        let mut len = (buf[1] & 0x7f) as usize;
        if len == 126 {
            ensure(&mut s, &mut buf, 4).await;
            len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
            idx = 4;
        }
        ensure(&mut s, &mut buf, idx + len).await;
        let payload = &buf[idx..idx + len];
        let v: Value = serde_json::from_slice(payload).unwrap();
        assert!(v["ingest"].is_object());
        assert!(v["outputs"].is_array());

        // masked Close frame exercises the recv-close branch
        s.write_all(&[0x88, 0x80, 0, 0, 0, 0]).await.unwrap();
    }
}
