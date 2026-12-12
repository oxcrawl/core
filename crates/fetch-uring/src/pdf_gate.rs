//! Decide when a large response body is a single PDF document.

pub(crate) fn permits_large_pdf(
    status: u16,
    headers: &[(String, String)],
    prefix: impl Iterator<Item = u8>,
) -> bool {
    status == 200
        && prefix.take(5).eq(*b"%PDF-")
        && oxcrawl_core::header_value(headers, "content-type").is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/pdf")
        })
        && oxcrawl_core::header_value(headers, "content-range").is_none()
        && oxcrawl_core::identity_content_encoding(headers)
}
