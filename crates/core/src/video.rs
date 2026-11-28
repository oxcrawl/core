use scraper::{ElementRef, Html, Selector};
use url::Url;

/// Return the publisher's description for a uniquely identified video page.
pub(crate) fn published_summary(html: &str, final_url: &str) -> Option<String> {
    if !html.contains("schema.org/VideoObject") {
        return None;
    }
    let mut page = Url::parse(final_url).ok()?;
    page.set_fragment(None);
    let doc = Html::parse_document(html);
    let scopes = Selector::parse("[itemscope][itemid][itemtype]").expect("static selector");
    let fields = Selector::parse("meta[itemprop][content]").expect("static selector");
    let mut videos = doc.select(&scopes).filter(|scope| {
        let attrs = scope.value();
        attrs.attr("itemtype").is_some_and(|types| {
            types.split_ascii_whitespace().any(|kind| {
                matches!(
                    kind,
                    "https://schema.org/VideoObject" | "http://schema.org/VideoObject"
                )
            })
        }) && attrs
            .attr("itemid")
            .and_then(|id| Url::parse(id).ok())
            .is_some_and(|mut id| {
                id.set_fragment(None);
                id == page
            })
    });
    let video = videos.next()?;
    if videos.next().is_some() {
        return None;
    }
    let mut properties = std::collections::HashMap::new();
    for (index, field) in video.select(&fields).take(129).enumerate() {
        if index == 128 {
            return None;
        }
        if field
            .ancestors()
            .filter_map(ElementRef::wrap)
            .take_while(|ancestor| *ancestor != video)
            .any(|ancestor| ancestor.value().attr("itemscope").is_some())
        {
            continue;
        }
        let attrs = field.value();
        let value = attrs.attr("content")?.trim();
        for property in attrs.attr("itemprop")?.split_ascii_whitespace() {
            if !value.is_empty()
                && matches!(
                    property,
                    "name"
                        | "description"
                        | "duration"
                        | "uploadDate"
                        | "requiresSubscription"
                        | "isAccessibleForFree"
                )
            {
                if properties
                    .insert(property, value)
                    .is_some_and(|prior| prior != value)
                {
                    return None;
                }
            }
        }
    }
    if properties
        .get("requiresSubscription")
        .is_some_and(|value| !value.eq_ignore_ascii_case("false"))
        || properties
            .get("isAccessibleForFree")
            .is_some_and(|value| !value.eq_ignore_ascii_case("true"))
    {
        return None;
    }
    let name = *properties.get("name")?;
    let description = *properties.get("description")?;
    if name.len() > 512
        || description.len() > 16_384
        || description
            .chars()
            .filter(|ch| ch.is_alphanumeric())
            .take(40)
            .count()
            < 40
    {
        return None;
    }
    let expanded = description
        .strip_suffix("...")
        .or_else(|| description.strip_suffix('…'))
        .and_then(|preview| youtube_description(&doc, &page, name, preview));
    let description = expanded.as_deref().unwrap_or(description);
    let duration = properties
        .get("duration")
        .filter(|value| value.len() <= 32 && value.starts_with('P'));
    let uploaded = properties
        .get("uploadDate")
        .filter(|value| value.len() <= 40 && value.starts_with(|ch: char| ch.is_ascii_digit()));
    if duration.is_none() && uploaded.is_none() {
        return None;
    }
    let mut summary = format!(
        "<article><h1>{}</h1><h2>Video description</h2>",
        escape(name),
    );
    for paragraph in description.lines().filter(|line| !line.trim().is_empty()) {
        summary.push_str(&format!("<p>{}</p>", escape(paragraph)));
    }
    for (label, value) in [("Duration", duration), ("Uploaded", uploaded)] {
        if let Some(value) = value {
            summary.push_str(&format!("<p>{label}: {}</p>", escape(value)));
        }
    }
    summary.push_str("</article>");
    Some(summary)
}

fn youtube_description(doc: &Html, page: &Url, name: &str, preview: &str) -> Option<String> {
    if page.scheme() != "https"
        || !matches!(page.host_str(), Some("youtube.com" | "www.youtube.com"))
        || page.port().is_some()
        || page.path() != "/watch"
    {
        return None;
    }
    let mut ids = page.query_pairs().filter(|(key, _)| key == "v");
    let (_, id) = ids.next()?;
    if ids.next().is_some()
        || id.len() != 11
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Player {
        playability_status: Playability,
        video_details: Video,
    }

    #[derive(serde::Deserialize)]
    struct Playability {
        status: String,
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Video {
        video_id: String,
        title: String,
        short_description: String,
        is_crawlable: bool,
        is_private: bool,
        is_unplugged_corpus: bool,
    }

    let selector = Selector::parse("script:not([src])").expect("static selector");
    let mut payloads = doc.select(&selector).filter_map(|script| {
        script
            .text()
            .next()?
            .trim()
            .strip_prefix("var ytInitialPlayerResponse = ")
    });
    let payload = payloads.next()?;
    if payload.len() > 256 * 1024 || payloads.next().is_some() {
        return None;
    }
    let player: Player = serde_json::from_str(payload.strip_suffix(';').unwrap_or(payload)).ok()?;
    let video = player.video_details;
    let full = video.short_description;
    if player.playability_status.status != "OK"
        || !video.is_crawlable
        || video.is_private
        || video.is_unplugged_corpus
        || video.video_id != id
        || video.title.trim() != name
        || full.len() > 16_384
    {
        return None;
    }
    // The microdata preview can omit line breaks present in the player text.
    let mut characters = full.chars().filter(|ch| !ch.is_whitespace());
    let prefix_matches = preview
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .all(|ch| characters.next() == Some(ch));
    (prefix_matches && characters.next().is_some()).then_some(full)
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_public_player_payload_can_expand_the_same_videos_description() {
        let url = "https://www.youtube.com/watch?v=abcdefghijk";
        let preview = "The publisher describes this particular demonstration with the";
        let description = "The publisher describes this particular\ndemonstration with the complete methodology.\nFinal result from the publisher.";
        let document = |payload: &serde_json::Value| {
            format!(
                r#"<main itemscope itemtype="https://schema.org/VideoObject" itemid="{url}">
                    <meta itemprop="name" content="A demonstration">
                    <meta itemprop="description" content="{preview}...">
                    <meta itemprop="duration" content="PT10M">
                </main><script>var ytInitialPlayerResponse = {payload};</script>"#
            )
        };
        let payload = json!({
            "playabilityStatus": {"status": "OK"},
            "videoDetails": {
                "videoId": "abcdefghijk", "title": "A demonstration", "shortDescription": description,
                "isCrawlable": true, "isPrivate": false, "isUnpluggedCorpus": false
            }
        });
        let summary = published_summary(&document(&payload), url).unwrap();
        assert!(summary.contains("Final result from the publisher."));
        assert!(summary.contains("</p><p>demonstration"));

        for (path, value) in [
            ("/playabilityStatus/status", json!("LOGIN_REQUIRED")),
            ("/videoDetails/videoId", json!("xxxxxxxxxxx")),
            ("/videoDetails/title", json!("Another video")),
            ("/videoDetails/isCrawlable", json!(false)),
            ("/videoDetails/isPrivate", json!(true)),
            (
                "/videoDetails/shortDescription",
                json!("Unrelated text should never replace the matching publisher description"),
            ),
        ] {
            let mut invalid = payload.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            let summary = published_summary(&document(&invalid), url).unwrap();
            assert!(summary.contains(&format!("{preview}...")));
            assert!(!summary.contains("Final result from the publisher."));
        }
    }
}
