//! MCP `fetch_page` for local clients. Stdio is the default transport.

use rmcp::handler::server::tool::ToolRouter;
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::{ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::{
    LocalEngine, LocalPage, PageQuery, fetch_page_bridged, fetch_pages_bridged, page_timeout_ms,
    parse_fetch_mode,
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

    #[cfg(target_os = "linux")]
    pub(crate) fn polling_accept(&self) -> bool {
        self.engine.is_polling()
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

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct FetchPagesArgs {
    /// Public http or https URLs. One call fetches them in parallel.
    urls: Vec<String>,
    /// `http` or `browser`. Defaults to http. Applies to every URL.
    #[serde(default = "http_mode")]
    fetch_mode: String,
    /// Page budget in milliseconds, from 1000 to 90000. Applies to every URL.
    #[serde(default)]
    page_timeout_ms: Option<u64>,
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

    #[tool(
        description = "Fetch many public URLs in parallel and return Markdown for each. Does not follow links. No account, API key, quota, or login."
    )]
    async fn fetch_pages(
        &self,
        Parameters(args): Parameters<FetchPagesArgs>,
    ) -> Json<Vec<LocalPage>> {
        let pages = match (
            parse_fetch_mode(&args.fetch_mode),
            page_timeout_ms(args.page_timeout_ms),
        ) {
            (Ok(fetch_mode), Ok(page_timeout_ms)) => {
                let queries = args
                    .urls
                    .into_iter()
                    .map(|url| PageQuery {
                        url,
                        fetch_mode,
                        page_timeout_ms,
                    })
                    .collect();
                fetch_pages_bridged(self.engine.clone(), queries).await
            }
            (Err(error), _) | (_, Err(error)) => {
                let url = args.urls.first().cloned().unwrap_or_default();
                vec![crate::LocalPage::failed(
                    &url,
                    "invalid_options",
                    "validation",
                    error,
                )]
            }
        };
        Json(pages)
    }
}

#[tool_handler(
    router = self.tool_router,
    name = "oxcrawl",
    instructions = "Use fetch_page for one public URL and fetch_pages for many URLs in parallel. This local server has no account, no quota, and does not follow links."
)]
impl rmcp::ServerHandler for LocalMcp {}

/// Serves MCP on stdin and stdout until the client disconnects.
pub async fn serve_stdio(server: LocalMcp) -> std::io::Result<()> {
    oxcrawl_async::island::initialize();
    oxcrawl_async::island::spawn(async move {
        let running = server
            .serve(rmcp::transport::io::stdio())
            .await
            .map_err(std::io::Error::other)?;
        running.waiting().await.map_err(std::io::Error::other)?;
        Ok(())
    })
    .await
}
