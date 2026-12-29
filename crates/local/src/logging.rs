//! Structured logging for `oxcrawl-local` (plain text or zero-dependency NDJSON).

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, FormattedFields};
use tracing_subscriber::registry::LookupSpan;

/// Supported log output formats for `oxcrawl-local`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// Parses `--log-format` / `OXCRAWL_LOCAL_LOG_FORMAT`.
pub fn parse_log_format(value: &str) -> Result<LogFormat, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "text" | "plain" => Ok(LogFormat::Text),
        "json" => Ok(LogFormat::Json),
        _ => Err("log format must be text or json".into()),
    }
}

/// Resolves log format from CLI flag or `OXCRAWL_LOCAL_LOG_FORMAT` (default: `text`).
pub fn resolve_log_format(explicit: Option<&str>) -> Result<LogFormat, String> {
    if let Some(value) = explicit {
        return parse_log_format(value);
    }
    if let Ok(value) = std::env::var("OXCRAWL_LOCAL_LOG_FORMAT")
        && !value.trim().is_empty()
    {
        return parse_log_format(&value);
    }
    Ok(LogFormat::Text)
}

/// Initializes the global `tracing` subscriber on `stderr`.
pub fn init_logging(format: LogFormat, default_filter: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| default_filter.into());
    match format {
        LogFormat::Text => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .with_env_filter(filter)
                .init();
        }
        LogFormat::Json => {
            tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .with_env_filter(filter)
                .fmt_fields(JsonFields)
                .event_format(JsonEventFormat)
                .init();
        }
    }
}

struct JsonVisitor {
    fields: Map<String, Value>,
}

impl JsonVisitor {
    fn new() -> Self {
        Self { fields: Map::new() }
    }
}

impl Visit for JsonVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        if let Some(number) = serde_json::Number::from_f64(value) {
            self.fields
                .insert(field.name().to_owned(), Value::Number(number));
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields
            .insert(field.name().to_owned(), Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields
            .insert(field.name().to_owned(), Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name().to_owned(), Value::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields
            .insert(field.name().to_owned(), Value::String(value.to_owned()));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.fields
            .insert(field.name().to_owned(), Value::String(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.fields
            .insert(field.name().to_owned(), Value::String(format!("{value:?}")));
    }
}

/// Formats span attributes as a JSON object string so [`JsonEventFormat`] can
/// merge ancestor span fields (such as `request_id` and `tool`) into events.
#[derive(Default)]
struct JsonFields;

impl<'writer> FormatFields<'writer> for JsonFields {
    fn format_fields<R: RecordFields>(
        &self,
        mut writer: Writer<'writer>,
        fields: R,
    ) -> fmt::Result {
        let mut visitor = JsonVisitor::new();
        fields.record(&mut visitor);
        let encoded = serde_json::to_string(&visitor.fields).map_err(|_| fmt::Error)?;
        writer.write_str(&encoded)
    }
}

/// Formats tracing events as single-line NDJSON objects without extra crate dependencies.
#[derive(Default)]
struct JsonEventFormat;

impl<S, N> FormatEvent<S, N> for JsonEventFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        let mut obj = Map::new();
        obj.insert("timestamp".to_owned(), Value::String(utc_rfc3339_now()));
        obj.insert(
            "level".to_owned(),
            Value::String(meta.level().as_str().to_owned()),
        );
        obj.insert("target".to_owned(), Value::String(meta.target().to_owned()));

        if let Some(scope) = ctx.event_scope() {
            for span in scope.from_root() {
                let extensions = span.extensions();
                if let Some(formatted) = extensions.get::<FormattedFields<N>>()
                    && let Ok(span_map) =
                        serde_json::from_str::<Map<String, Value>>(&formatted.fields)
                {
                    for (key, value) in span_map {
                        obj.insert(key, value);
                    }
                }
            }
        }

        let mut visitor = JsonVisitor::new();
        event.record(&mut visitor);
        if let Some(message) = visitor.fields.remove("message") {
            obj.insert("message".to_owned(), message);
        }
        for (key, value) in visitor.fields {
            obj.insert(key, value);
        }

        let line = serde_json::to_string(&Value::Object(obj)).map_err(|_| fmt::Error)?;
        writeln!(writer, "{line}")
    }
}

fn utc_rfc3339_now() -> String {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format_unix_rfc3339(duration.as_secs(), duration.subsec_millis())
}

/// Converts Unix epoch seconds and milliseconds to an RFC 3339 UTC timestamp.
fn format_unix_rfc3339(secs: u64, millis: u32) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;

    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone)]
    struct BufferWriter(Arc<Mutex<Vec<u8>>>);

    struct GuardWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for GuardWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for BufferWriter {
        type Writer = GuardWriter;

        fn make_writer(&'a self) -> Self::Writer {
            GuardWriter(Arc::clone(&self.0))
        }
    }

    #[test]
    fn parse_log_format_accepts_text_and_json() {
        assert_eq!(parse_log_format("text").unwrap(), LogFormat::Text);
        assert_eq!(parse_log_format("JSON").unwrap(), LogFormat::Json);
        assert!(parse_log_format("yaml").is_err());
    }

    #[test]
    fn format_unix_rfc3339_matches_known_timestamps() {
        assert_eq!(format_unix_rfc3339(0, 0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_unix_rfc3339(1_700_000_000, 42),
            "2023-11-14T22:13:20.042Z"
        );
    }

    #[test]
    fn json_formatter_emits_ndjson_with_span_and_event_fields() {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(BufferWriter(Arc::clone(&buffer)))
            .with_ansi(false)
            .fmt_fields(JsonFields)
            .event_format(JsonEventFormat)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("http_request", request_id = "req-42", path = "/mcp");
            let _guard = span.enter();
            tracing::info!(status = 200u16, duration_ms = 17u64, "page fetched");
        });

        let raw = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        let line = raw.trim();
        let parsed: Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed["level"], "INFO");
        assert_eq!(parsed["request_id"], "req-42");
        assert_eq!(parsed["path"], "/mcp");
        assert_eq!(parsed["status"], 200);
        assert_eq!(parsed["duration_ms"], 17);
        assert_eq!(parsed["message"], "page fetched");
        assert!(parsed["timestamp"].as_str().unwrap().ends_with('Z'));
    }
}
