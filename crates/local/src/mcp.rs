//! MCP `fetch_page` for local clients. Stdio is the default transport.

use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::{ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::{
    LocalEngine, LocalPage, PageQuery, fetch_page_bridged, page_timeout_ms, parse_fetch_mode,
};

#[derive(Clone)]
pub struct LocalMcp {
    engine: LocalEngine,
    tool_router: ToolRouter<Self>,
}

impl LocalMcp {
    pub fn new(engine: LocalEngine) -> Self {
        Self {
            engine,
            tool_router: Self::tool_router(),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct FetchArgs {
    /// Public http or https URL.
    url: String,
    /// `http` or `browser`. Defaults to http.
    #[serde(default = "http_mode")]
    fetch_mode: String,
    /// Page budget in milliseconds, from 1000 to 90000.
    #[serde(default)]
    page_timeout_ms: Option<u64>,
}

fn http_mode() -> String {
    "http".into()
}

#[tool_router]
impl LocalMcp {
    #[tool(
        description = "Fetch one public URL and return Markdown. Does not follow links. No account, API key, or login."
    )]
    async fn fetch_page(&self, Parameters(args): Parameters<FetchArgs>) -> Json<LocalPage> {
        let page = match (
            parse_fetch_mode(&args.fetch_mode),
            page_timeout_ms(args.page_timeout_ms),
        ) {
            (Ok(fetch_mode), Ok(page_timeout_ms)) => {
                fetch_page_bridged(
                    self.engine.clone(),
                    PageQuery {
                        url: args.url,
                        fetch_mode,
                        page_timeout_ms,
                    },
                )
                .await
            }
            (Err(error), _) | (_, Err(error)) => {
                crate::LocalPage::failed(&args.url, "invalid_options", "validation", error)
            }
        };
        Json(page)
    }
}

#[tool_handler(
    router = self.tool_router,
    name = "oxcrawl",
    instructions = "Use fetch_page to turn one public URL into Markdown. This local server has no account, no quota, and does not crawl a site."
)]
impl rmcp::ServerHandler for LocalMcp {}

/// Serves MCP on stdin and stdout until the client disconnects.
pub async fn serve_stdio(server: LocalMcp) -> std::io::Result<()> {
    crawl4rs_async::island::initialize();
    crawl4rs_async::island::spawn(async move {
        let running = server
            .serve(rmcp::transport::io::stdio())
            .await
            .map_err(std::io::Error::other)?;
        running.waiting().await.map_err(std::io::Error::other)?;
        Ok(())
    })
    .await
}
