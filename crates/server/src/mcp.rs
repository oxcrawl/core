//! MCP tools over the same crawl service as `/v1`.
//!
//! `fetch_page` and `extract` run one page. `crawl` admits a job and returns its id.
//! `read_crawl` reads that job's status and pages.

use crate::service::{CrawlService, FetchOutcome};
use axum::response::IntoResponse;
use crate::v1::{self, CrawlBody, PageBody};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ErrorData};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::{tool, tool_router, ServiceExt};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

#[derive(Clone)]
pub struct Mcp {
    service: Arc<CrawlService>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct FetchArgs {
    url: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct CrawlArgs {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    urls: Vec<String>,
    #[serde(default)]
    max_pages: Option<usize>,
    #[serde(default)]
    max_depth: Option<u32>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct ExtractArgs {
    url: String,
    #[serde(default)]
    css_selector: Option<String>,
    #[serde(default)]
    instruction: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct ReadArgs {
    crawl_id: String,
}

#[tool_router(server_handler)]
impl Mcp {
    pub fn new(service: Arc<CrawlService>) -> Self {
        Self { service }
    }

    #[tool(description = "Fetch one URL. Returns a page card: title, markdown excerpt, links, status, and block reason.")]
    async fn fetch_page(
        &self,
        Parameters(args): Parameters<FetchArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let body = PageBody {
            url: args.url,
            fetch_mode: Some("http".into()),
            user_agent: None,
            css_selector: None,
            headers: Vec::new(),
            js_code: Vec::new(),
            session_id: None,
            screenshot: false,
            pdf: false,
            instruction: None,
        };
        self.one_page(body).await
    }

    #[tool(description = "Admit a bounded crawl. Returns a crawl id. Read pages with read_crawl.")]
    async fn crawl(
        &self,
        Parameters(args): Parameters<CrawlArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let body = CrawlBody {
            url: args.url,
            urls: args.urls,
            webhook_url: None,
            fetch_mode: Some("http".into()),
            max_depth: args.max_depth,
            max_pages: args.max_pages,
        };
        let urls = v1::crawl_urls(&body);
        let cfg = v1::crawl_config(&body);
        match self.service.admit("mcp", urls, cfg, None, None).await {
            Ok(outcome) => {
                let crawl_id = match outcome {
                    crate::service::AdmitOutcome::Created { crawl_id }
                    | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
                };
                Ok(text_result(json!({"crawl_id": crawl_id, "status": "running"})))
            }
            Err(err) => Err(ErrorData::invalid_params(err, None)),
        }
    }

    #[tool(description = "Fetch one URL and return structured extraction from a CSS selector or an instruction.")]
    async fn extract(
        &self,
        Parameters(args): Parameters<ExtractArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let mut cfg = v1::page_config(&PageBody {
            url: args.url.clone(),
            fetch_mode: Some("http".into()),
            user_agent: None,
            css_selector: args.css_selector.clone(),
            headers: Vec::new(),
            js_code: Vec::new(),
            session_id: None,
            screenshot: false,
            pdf: false,
            instruction: args.instruction.clone(),
        });
        if let Some(selector) = args.css_selector {
            cfg.extraction = crawl4rs_core::ExtractionMode::Css(crawl4rs_core::CssSchema {
                name: "extract".into(),
                base_selector: selector,
                fields: vec![crawl4rs_core::CssField {
                    name: "text".into(),
                    ..crawl4rs_core::CssField::default()
                }],
                ..crawl4rs_core::CssSchema::default()
            });
        }
        match self.service.fetch_page("mcp", cfg, &args.url).await {
            Ok(FetchOutcome::Page(document)) => Ok(text_result(json!({
                "card": document.card,
                "extracted": document.extracted,
            }))),
            Ok(FetchOutcome::Remote { peer }) => {
                Err(ErrorData::invalid_params(format!("host owner is {peer}"), None))
            }
            Err(err) => Err(ErrorData::invalid_params(err, None)),
        }
    }

    #[tool(description = "Read a crawl's status and the pages finished so far.")]
    async fn read_crawl(
        &self,
        Parameters(args): Parameters<ReadArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let header = self
            .service
            .header(&args.crawl_id)
            .await
            .map_err(|err| ErrorData::invalid_params(err, None))?
            .ok_or_else(|| ErrorData::invalid_params("missing crawl", None))?;
        let pages = self
            .service
            .pages(&args.crawl_id, 0, 50)
            .await
            .map_err(|err| ErrorData::invalid_params(err, None))?;
        let events = self
            .service
            .events_after(&args.crawl_id, 0)
            .await
            .map_err(|err| ErrorData::invalid_params(err, None))?;
        Ok(text_result(json!({
            "crawl_id": header.id,
            "status": header.status,
            "pages": pages,
            "events": events,
        })))
    }

    async fn one_page(&self, body: PageBody) -> Result<CallToolResult, ErrorData> {
        let url = body.url.clone();
        let cfg = v1::page_config(&body);
        match self.service.fetch_page("mcp", cfg, &url).await {
            Ok(FetchOutcome::Page(document)) => Ok(text_result(json!(document.card))),
            Ok(FetchOutcome::Remote { peer }) => {
                Err(ErrorData::invalid_params(format!("host owner is {peer}"), None))
            }
            Err(err) => Err(ErrorData::invalid_params(err, None)),
        }
    }
}

fn text_result(value: serde_json::Value) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(value.to_string())])
}

pub fn http_service(service: Arc<CrawlService>) -> StreamableHttpService<Mcp, LocalSessionManager> {
    StreamableHttpService::new(
        move || Ok(Mcp::new(Arc::clone(&service))),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    )
}

pub async fn serve_stdio(service: Arc<CrawlService>) -> Result<(), std::io::Error> {
    let running = Mcp::new(service)
        .serve(rmcp::transport::io::stdio())
        .await
        .map_err(std::io::Error::other)?;
    running.waiting().await.map_err(std::io::Error::other)?;
    Ok(())
}

pub async fn serve_mcp_http(
    addr: &str,
    service: Arc<CrawlService>,
    token: Option<String>,
) -> std::io::Result<()> {
    let token = Arc::new(token.filter(|value| !value.is_empty()));
    let app = axum::Router::new()
        .nest_service("/mcp", http_service(service))
        .layer(axum::middleware::from_fn(move |request: axum::extract::Request, next: axum::middleware::Next| {
            let token = Arc::clone(&token);
            async move {
                if let Some(expected) = token.as_ref() {
                    let header = request
                        .headers()
                        .get("x-api-token")
                        .and_then(|value| value.to_str().ok());
                    let bearer = request
                        .headers()
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.strip_prefix("Bearer "));
                    if header != Some(expected.as_str()) && bearer != Some(expected.as_str()) {
                        return axum::http::StatusCode::UNAUTHORIZED.into_response();
                    }
                }
                next.run(request).await
            }
        }));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await
}

#[cfg(test)]
fn tool_names() -> Vec<String> {
    Mcp::tool_router()
        .list_all()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn agent_tools_are_fetch_crawl_extract_and_read() {
        let names = super::tool_names();
        assert_eq!(
            names,
            vec![
                "crawl".to_string(),
                "extract".to_string(),
                "fetch_page".to_string(),
                "read_crawl".to_string(),
            ]
        );
    }
}
