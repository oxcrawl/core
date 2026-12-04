//! Store full page bodies as artifacts and restore them for result delivery.

use crawl4rs_control::BlobStore;
use crawl4rs_core::{ArtifactRef, CARD_MARKDOWN_CHARS, PageDocument, artifact_key, object_key};
use futures_util::future::join_all;
use serde_json::Value;

const FIELDS: [(&str, &str); 3] = [
    ("markdown", "markdown"),
    ("html", "cleaned"),
    ("raw_html", "html"),
];
const INLINE_MARKDOWN_BYTES: usize = 64 * 1024;

struct BodyArtifact<'a> {
    key: &'a str,
    bytes: Option<u64>,
}

fn artifacts(body: &Value) -> &[Value] {
    body.get("artifacts")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn inline_body<'a>(body: &'a Value, field: &str) -> Option<&'a str> {
    body.get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn offloaded_fields(
    body: &Value,
    include_html: bool,
) -> impl Iterator<Item = (&'static str, BodyArtifact<'_>)> {
    FIELDS.into_iter().filter_map(move |(field, kind)| {
        if (!include_html && field != "markdown") || inline_body(body, field).is_some() {
            return None;
        }
        artifacts(body).iter().find_map(|artifact| {
            if artifact.get("kind")?.as_str()? != kind {
                return None;
            }
            let key = artifact.get("key")?.as_str()?;
            let bytes = artifact.get("bytes").and_then(Value::as_u64);
            Some((field, BodyArtifact { key, bytes }))
        })
    })
}

pub(super) fn declared_bytes(body: &Value, include_html: bool) -> u64 {
    offloaded_fields(body, include_html)
        .filter_map(|(_, artifact)| artifact.bytes)
        .fold(0, u64::saturating_add)
}

pub(super) fn missing(body: &Value, field: &str, kind: &str) -> bool {
    inline_body(body, field).is_none()
        && artifacts(body).iter().any(|artifact| {
            artifact.get("kind").and_then(Value::as_str) == Some(kind)
                && artifact
                    .get("bytes")
                    .and_then(Value::as_u64)
                    .is_some_and(|bytes| bytes > 0)
        })
}

pub(super) async fn offload(
    blobs: &dyn BlobStore,
    tenant: &str,
    document: &mut PageDocument,
) -> Result<(), String> {
    let mut objects = Vec::with_capacity(FIELDS.len());
    if !document.markdown.is_empty() {
        objects.push(("markdown", document.markdown.as_bytes()));
    }
    if !document.html.is_empty() {
        objects.push(("cleaned", document.html.as_bytes()));
    }
    if !document.raw_html.is_empty()
        && !document
            .artifacts
            .iter()
            .any(|artifact| artifact.kind == "html")
    {
        objects.push(("html", document.raw_html.as_bytes()));
    }
    let refs = store_artifact_set(blobs, tenant, objects).await?;
    document.artifacts.extend(refs);
    // The bounded TiKV copy avoids an object read after publication.
    if document.markdown.len() > INLINE_MARKDOWN_BYTES {
        document.markdown.clear();
    }
    document.html.clear();
    document.raw_html.clear();
    Ok(())
}

/// Drain the fixed fan-out of writes before the caller publishes references.
pub(super) async fn store_artifact_set(
    blobs: &dyn BlobStore,
    tenant: &str,
    objects: Vec<(&'static str, &[u8])>,
) -> Result<Vec<ArtifactRef>, String> {
    assert!(objects.len() <= 4, "per-page artifact fan-out");
    let pending = objects
        .into_iter()
        .map(|(kind, bytes)| put_artifact(blobs, tenant, kind, bytes));
    join_all(pending).await.into_iter().collect()
}

pub(super) async fn put_artifact(
    blobs: &dyn BlobStore,
    tenant: &str,
    kind: &str,
    bytes: &[u8],
) -> Result<ArtifactRef, String> {
    let key = artifact_key(tenant, bytes);
    blobs
        .put(&key, bytes)
        .await
        .map_err(|error| format!("delivery failed for {kind}: {error}"))?;
    Ok(ArtifactRef {
        kind: kind.to_string(),
        key,
        bytes: bytes.len() as u64,
    })
}

pub(super) async fn hydrate(blobs: &dyn BlobStore, body: &mut Value, include_html: bool) {
    if let Some(markdown) = verified_preview(body).await {
        body["markdown"] = Value::String(markdown);
    }

    let reads = offloaded_fields(body, include_html)
        .map(|(field, artifact)| async move { (field, read_body(blobs, artifact).await) });
    let loaded = join_all(reads).await;
    for (field, text) in loaded {
        if let Some(text) = text {
            body[field] = Value::String(text);
        }
    }
}

async fn verified_preview(body: &Value) -> Option<String> {
    let (_, artifact) = offloaded_fields(body, false).next()?;
    let preview = inline_body(body.get("card")?, "markdown")?;
    if preview.len() > CARD_MARKDOWN_CHARS * 4 || artifact.bytes != Some(preview.len() as u64) {
        return None;
    }
    let (_, expected) = artifact.key.rsplit_once('.')?;
    let (preview, expected) = (preview.to_owned(), expected.to_owned());
    // A truncated card can still match the full body's byte length.
    crawl4rs_core::run_cpu(move || (object_key(preview.as_bytes()) == expected).then_some(preview))
        .await
}

async fn read_body(blobs: &dyn BlobStore, artifact: BodyArtifact<'_>) -> Option<String> {
    let bytes = blobs.get(artifact.key).await.ok()??;
    if artifact
        .bytes
        .is_some_and(|declared| declared != bytes.len() as u64)
    {
        return None;
    }
    let expected = content_hash(artifact.key).map(str::to_owned);
    crawl4rs_core::run_cpu(move || {
        if expected.is_some_and(|hash| !hash.eq_ignore_ascii_case(&object_key(&bytes))) {
            return None;
        }
        String::from_utf8(bytes).ok()
    })
    .await
}

fn content_hash(key: &str) -> Option<&str> {
    // Legacy, opaque keys can still be read and validated against their size.
    let (tenant, hash) = key.split_once('.')?;
    [tenant, hash]
        .into_iter()
        .all(|part| part.len() == 16 && part.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then_some(hash)
}

#[cfg(test)]
mod tests {
    use super::super::test_support::DelayedBlobs;
    use super::*;
    use crawl4rs_core::CrawlResult;
    use serde_json::json;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn page_bodies_upload_and_hydrate_in_one_object_round_trip_each() {
        let blobs = DelayedBlobs::default();
        let mut document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        document.markdown = "markdown body".into();
        document.html = "cleaned body".into();
        document.raw_html = "raw body".into();
        let expected = serde_json::to_value(&document).unwrap();
        let started = tokio::time::Instant::now();
        offload(&blobs, "tenant", &mut document).await.unwrap();
        assert!(
            (Duration::from_millis(100)..=Duration::from_millis(101)).contains(&started.elapsed())
        );
        assert_eq!(blobs.completed.load(Ordering::Relaxed), 3);
        assert!(
            !document.markdown.is_empty()
                && document.html.is_empty()
                && document.raw_html.is_empty()
        );
        let mut body = serde_json::to_value(document).unwrap();
        let started = tokio::time::Instant::now();
        hydrate(&blobs, &mut body, true).await;
        assert!(
            (Duration::from_millis(100)..=Duration::from_millis(101)).contains(&started.elapsed())
        );
        for field in ["markdown", "html", "raw_html"] {
            assert_eq!(body[field], expected[field]);
        }
        let mut markdown_only = body.clone();
        for field in ["markdown", "html", "raw_html"] {
            markdown_only[field] = json!("");
        }
        let reads = blobs.reads.load(Ordering::Relaxed);
        hydrate(&blobs, &mut markdown_only, false).await;
        assert_eq!(blobs.reads.load(Ordering::Relaxed) - reads, 1);
        assert_eq!(markdown_only["markdown"], expected["markdown"]);
        assert_eq!(markdown_only["html"], "");
        assert_eq!(markdown_only["raw_html"], "");
        // Existing inline fields must not be replaced by an object read.
        body["markdown"] = json!("inline");
        hydrate(&blobs, &mut body, true).await;
        assert_eq!(body["markdown"], "inline");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_parallel_upload_drains_writes_and_does_not_clear_bodies() {
        let blobs = DelayedBlobs {
            fail: true,
            ..Default::default()
        };
        let mut document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        document.markdown = "fail".into();
        document.html = "cleaned".into();
        document.raw_html = "raw".into();
        assert!(offload(&blobs, "tenant", &mut document).await.is_err());
        assert_eq!(blobs.completed.load(Ordering::Relaxed), 3);
        assert_eq!(document.markdown, "fail");
        assert_eq!(document.html, "cleaned");
        assert_eq!(document.raw_html, "raw");
        assert!(document.artifacts.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn verified_complete_card_avoids_object_read_but_truncated_card_does_not() {
        let blobs = DelayedBlobs::default();
        let text = "完整正文 · complete body";
        let refs = store_artifact_set(&blobs, "tenant", vec![("markdown", text.as_bytes())])
            .await
            .unwrap();
        let mut body = json!({"markdown": "", "card": {"markdown": text}, "artifacts": refs});
        hydrate(&blobs, &mut body, false).await;
        assert_eq!(body["markdown"], text);
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 0);

        // Truncation adds a three-byte ellipsis: a preview can have exactly
        // the original byte length. Length alone must never authorize reuse.
        let full = "x".repeat(crawl4rs_core::CARD_MARKDOWN_CHARS + 3);
        let preview = format!("{}…", "x".repeat(crawl4rs_core::CARD_MARKDOWN_CHARS));
        assert_eq!(full.len(), preview.len());
        let refs = store_artifact_set(&blobs, "tenant", vec![("markdown", full.as_bytes())])
            .await
            .unwrap();
        let mut body = json!({"markdown": "", "card": {"markdown": preview}, "artifacts": refs});
        hydrate(&blobs, &mut body, false).await;
        assert_eq!(body["markdown"], full);
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hydration_checks_the_size_and_hash_of_canonical_objects() {
        let blobs = DelayedBlobs::default();
        let full = b"expected";
        let reference = put_artifact(&blobs, "tenant", "markdown", full)
            .await
            .unwrap();
        let stored = json!({"markdown": "", "artifacts": [&reference]});
        for wrong in [b"short".as_slice(), b"mismatch", b"expected!"] {
            blobs
                .objects
                .lock()
                .unwrap()
                .insert(reference.key.clone(), wrong.to_vec());
            let mut body = stored.clone();
            hydrate(&blobs, &mut body, false).await;
            assert!(missing(&body, "markdown", "markdown"));
        }
        blobs
            .objects
            .lock()
            .unwrap()
            .insert(reference.key, full.to_vec());
        let mut body = stored;
        hydrate(&blobs, &mut body, false).await;
        assert_eq!(body["markdown"], "expected");
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_objects_without_size_metadata_can_still_be_read() {
        let blobs = DelayedBlobs::default();
        blobs
            .put("legacy-markdown", b"previous result")
            .await
            .unwrap();
        let mut body = json!({
            "markdown": "",
            "artifacts": [{"kind": "markdown", "key": "legacy-markdown"}],
        });
        hydrate(&blobs, &mut body, false).await;
        assert_eq!(body["markdown"], "previous result");
    }
}
