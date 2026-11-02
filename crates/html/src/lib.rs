//! HTML cleaning, link and media extraction, and Markdown.
//!
//! The conversion rules are original. They follow Crawl4AI's documented outputs
//! (raw, cleaned, fit) without translating the vendored html2text sources.

mod coding;
mod filter;
mod process;
mod token;

pub use coding::{decode_full, BrotliDecoder, DecodeError, ZstdDecoder};
pub use process::HtmlProcessor;
pub use token::{tokenize, Tok};
