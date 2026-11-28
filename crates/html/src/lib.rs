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

pub use coding::{
    BodyOutput, BrotliDecoder, DecodeError, ZstdDecoder, decode_content_encodings, decode_full,
    decode_up_to,
};
pub use process::HtmlProcessor;
pub use token::{Tok, tokenize};
