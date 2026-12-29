//! Shared MCP router. Loopback has no token. A configured token is a local
//! shared secret, not an account.

use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};

use crate::{LocalEngine, LocalMcp, browser_status, tokens_match};

pub(crate) fn mcp_router(
    server: LocalMcp,
    token: Option<String>,
    allowed_hosts: Vec<String>,
) -> Router {
    let mut config = StreamableHttpServerConfig::default().with_json_response(true);
    for host in allowed_hosts {
        if !config
            .allowed_hosts
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(&host))
        {
            config.allowed_hosts.push(host);
        }
    }
    let engine = server.engine().clone();
    let mcp = StreamableHttpService::new(
        {
            let server = server.clone();
            move || Ok(server.clone())
        },
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let protected = Router::new()
        .nest_service("/mcp", mcp)
        .route(
            "/stats",
            get({
                let engine = engine.clone();
                move || {
                    let engine = engine.clone();
                    async move { Json(engine.stats_snapshot()) }
                }
            }),
        )
        .route(
            "/metrics",
            get({
                let engine = engine.clone();
                move || {
                    let engine = engine.clone();
                    async move {
                        (
                            [(
                                header::CONTENT_TYPE,
                                "text/plain; version=0.0.4; charset=utf-8",
                            )],
                            engine.stats_snapshot().to_prometheus(),
                        )
                    }
                }
            }),
        )
        .layer(axum::middleware::from_fn({
            let engine = engine.clone();
            move |request: Request, next: Next| {
                let token = token.clone();
                let engine = engine.clone();
                async move { authorize(token.as_deref(), &engine, request, next).await }
            }
        }));
    let health = Router::new().route(
        "/healthz",
        get({
            let engine = engine.clone();
            move || {
                let engine = engine.clone();
                async move {
                    Json(serde_json::json!({
                        "status": "ok",
                        "version": env!("CARGO_PKG_VERSION"),
                        "io_driver": engine.driver(),
                        "browser": browser_status(),
                        "uptime_secs": engine.stats().uptime_secs(),
                    }))
                }
            }
        }),
    );
    health.merge(protected).layer(axum::middleware::from_fn(
        move |request: Request, next: Next| {
            let engine = engine.clone();
            async move { observe_request(&engine, request, next).await }
        },
    ))
}

async fn observe_request(engine: &LocalEngine, request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let started = Instant::now();
    engine.stats().record_http_request();
    let response = next.run(request).await;
    let status = response.status().as_u16();
    let duration_ms = started.elapsed().as_millis() as u64;
    if path != "/healthz" {
        tracing::info!(
            method = %method,
            path = %path,
            status,
            duration_ms,
            "http request"
        );
    }
    response
}

async fn authorize(
    token: Option<&str>,
    engine: &LocalEngine,
    request: Request,
    next: Next,
) -> Response {
    let Some(expected) = token else {
        return next.run(request).await;
    };
    let presented = request
        .headers()
        .get("x-oxcrawl-local-token")
        .and_then(|value| value.to_str().ok())
        .or_else(|| {
            request
                .headers()
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| {
                    value
                        .strip_prefix("Bearer ")
                        .or_else(|| value.strip_prefix("bearer "))
                })
        });
    if presented.is_some_and(|value| tokens_match(expected, value.trim())) {
        next.run(request).await
    } else {
        engine.stats().record_http_unauthorized();
        StatusCode::UNAUTHORIZED.into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;

    use super::*;
    use crate::{bootstrap, parse_allowed_hosts};

    fn initialize_request(host: &str, token: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/mcp")
            .header("host", host)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        builder
            .body(Body::from(
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"0.1.0"}}}"#,
            ))
            .unwrap()
    }

    async fn send(app: &Router, request: Request<Body>) -> StatusCode {
        TowerToHyperService::new(app.clone())
            .call(request)
            .await
            .unwrap()
            .status()
    }

    #[test]
    fn allowed_hosts_extends_loopback_without_disabling_validation() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        let engine = runtime.block_on(bootstrap()).unwrap();
        let server = LocalMcp::new(engine);

        let default_app = mcp_router(server.clone(), Some("secret".into()), Vec::new());
        let configured_app = mcp_router(
            server,
            Some("secret".into()),
            parse_allowed_hosts(&["oxcrawl.lan, 192.168.1.10:8765".into()]).unwrap(),
        );

        let tokio_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio_rt.block_on(async {
            // Missing token returns 401 before reaching Host check.
            assert_eq!(
                send(&default_app, initialize_request("oxcrawl.lan", None)).await,
                StatusCode::UNAUTHORIZED
            );

            // Default allowlist rejects LAN Host header with 403.
            assert_eq!(
                send(
                    &default_app,
                    initialize_request("oxcrawl.lan", Some("secret"))
                )
                .await,
                StatusCode::FORBIDDEN
            );

            // Configured Host header succeeds.
            assert_eq!(
                send(
                    &configured_app,
                    initialize_request("oxcrawl.lan", Some("secret"))
                )
                .await,
                StatusCode::OK
            );

            // Default loopback entries remain allowed.
            assert_eq!(
                send(
                    &configured_app,
                    initialize_request("127.0.0.1:8765", Some("secret"))
                )
                .await,
                StatusCode::OK
            );

            // Unlisted hosts are still rejected.
            assert_eq!(
                send(
                    &configured_app,
                    initialize_request("evil.example", Some("secret"))
                )
                .await,
                StatusCode::FORBIDDEN
            );
        });
    }

    #[test]
    fn parse_allowed_hosts_rejects_schemes_paths_and_wildcards() {
        assert_eq!(
            parse_allowed_hosts(&[" oxcrawl.lan , 10.0.0.5:8765 ".into(), "oxcrawl.lan".into()])
                .unwrap(),
            vec!["oxcrawl.lan".to_owned(), "10.0.0.5:8765".to_owned()]
        );
        assert!(parse_allowed_hosts(&["https://oxcrawl.lan".into()]).is_err());
        assert!(parse_allowed_hosts(&["oxcrawl.lan/mcp".into()]).is_err());
        assert!(parse_allowed_hosts(&["*".into()]).is_err());
    }

    #[test]
    fn observability_endpoints_report_health_stats_and_metrics() {
        let runtime = compio::runtime::Runtime::new().unwrap();
        let engine = runtime.block_on(bootstrap()).unwrap();
        let server = LocalMcp::new(engine);
        let app = mcp_router(server, Some("secret".into()), Vec::new());

        let tokio_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio_rt.block_on(async {
            // /healthz does not require auth.
            let health_req = Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(Body::empty())
                .unwrap();
            assert_eq!(send(&app, health_req).await, StatusCode::OK);

            // /stats and /metrics require auth when a token is configured.
            let unauth_stats = Request::builder()
                .method(Method::GET)
                .uri("/stats")
                .body(Body::empty())
                .unwrap();
            assert_eq!(send(&app, unauth_stats).await, StatusCode::UNAUTHORIZED);

            let auth_stats = Request::builder()
                .method(Method::GET)
                .uri("/stats")
                .header("authorization", "Bearer secret")
                .body(Body::empty())
                .unwrap();
            let resp = TowerToHyperService::new(app.clone())
                .call(auth_stats)
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = http_body_util::BodyExt::collect(resp.into_body())
                .await
                .unwrap()
                .to_bytes();
            let stats: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert!(stats["http_requests_total"].as_u64().unwrap() >= 3);
            assert_eq!(stats["http_unauthorized_total"].as_u64().unwrap(), 1);

            let auth_metrics = Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .header("authorization", "Bearer secret")
                .body(Body::empty())
                .unwrap();
            let resp = TowerToHyperService::new(app.clone())
                .call(auth_metrics)
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = http_body_util::BodyExt::collect(resp.into_body())
                .await
                .unwrap()
                .to_bytes();
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            assert!(text.contains("oxcrawl_local_http_requests_total"));
            assert!(text.contains("oxcrawl_local_http_unauthorized_total 1"));
        });
    }
}
