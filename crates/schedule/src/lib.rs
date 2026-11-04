//! Politeness, deep crawl, adaptive stopping, and sitemap seeding.
//! These run on the Tokio control plane and only enqueue URLs onto a fetcher.

mod adaptive;
mod deep;
mod limit;
mod robots;
mod seed;
mod spill;
mod window;

pub use adaptive::adaptive_crawl;
pub use deep::{deep_crawl, Checkpoint};
pub use limit::TokenLimiter;
pub use robots::{parse_robots, RobotsCache, RobotsTxt};
pub use seed::seed_sitemaps;
