//! HTML cleaning, link and media extraction, and Markdown.
//!
//! Markdown structure comes from `htmd` (html5ever). Link targets, formulas,
//! and code fences stay crawl-specific. This is not the terminal `html2text`
//! renderer, and it does not translate Crawl4AI's vendored Python sources.

mod coding;
mod filter;
mod github;
mod markdown;
mod process;
mod token;

pub use coding::{BrotliDecoder, DecodeError, ZstdDecoder, decode_full};
pub use process::HtmlProcessor;
pub use token::{Tok, tokenize};
