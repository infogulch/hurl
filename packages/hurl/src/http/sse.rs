/*
 * Hurl (https://hurl.dev)
 * Copyright (C) 2026 Orange
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *          http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */
use std::ops::ControlFlow;

use crate::jsonpath::JsonPathQuery;

use super::header::{CONTENT_TYPE, HeaderVec};

/// A single parsed Server-Sent Event according to the WHATWG EventSource specification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SseEvent {
    pub event: String,
    pub data: String,
    pub id: Option<String>,
    pub retry: Option<u64>,
}

impl SseEvent {
    /// Converts this SSE event to a JSON object with `event`, `data`, optional `data_json`,
    /// optional `id`, and optional `retry`.
    pub fn to_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        map.insert(
            "event".to_string(),
            serde_json::Value::String(self.event.clone()),
        );
        map.insert(
            "data".to_string(),
            serde_json::Value::String(self.data.clone()),
        );
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&self.data) {
            map.insert("data_json".to_string(), parsed);
        }
        if let Some(id) = &self.id {
            map.insert("id".to_string(), serde_json::Value::String(id.clone()));
        }
        if let Some(retry) = self.retry {
            map.insert("retry".to_string(), serde_json::Value::Number(retry.into()));
        }
        serde_json::Value::Object(map)
    }
}

/// Incremental WHATWG SSE line scanner handling CR, LF, CRLF, and a leading UTF-8 BOM.
#[derive(Debug, Default)]
struct SseLineScanner {
    line_buf: Vec<u8>,
    started: bool,
    pending_cr: bool,
}

impl SseLineScanner {
    /// Feeds `bytes` into the scanner, invoking `on_line` for each complete line.
    /// Stops early if `on_line` returns [`ControlFlow::Break`] and returns `(bytes_consumed, Some(val))`.
    fn feed<T, F>(&mut self, bytes: &[u8], mut on_line: F) -> (usize, Option<T>)
    where
        F: FnMut(Vec<u8>) -> ControlFlow<T>,
    {
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            i += 1;

            if self.pending_cr {
                self.pending_cr = false;
                if b == b'\n' {
                    continue;
                }
            }

            if b == b'\n' || b == b'\r' {
                if b == b'\r' {
                    if i < bytes.len() && bytes[i] == b'\n' {
                        i += 1;
                    } else if i == bytes.len() {
                        self.pending_cr = true;
                    }
                }
                let line = self.take_line();
                if let ControlFlow::Break(val) = on_line(line) {
                    return (i, Some(val));
                }
            } else {
                self.line_buf.push(b);
            }
        }
        (bytes.len(), None)
    }

    fn take_line(&mut self) -> Vec<u8> {
        let mut raw = std::mem::take(&mut self.line_buf);
        if !self.started {
            self.started = true;
            if raw.starts_with(b"\xEF\xBB\xBF") {
                raw.drain(..3);
            }
        }
        raw
    }

    fn take_remaining(&mut self) -> Option<Vec<u8>> {
        if self.line_buf.is_empty() {
            None
        } else {
            Some(self.take_line())
        }
    }
}

#[derive(Debug, Default)]
struct SseEventState {
    event_type: String,
    data_lines: Vec<String>,
    last_event_id: String,
    retry: Option<u64>,
}

impl SseEventState {
    fn process_line(&mut self, raw: &[u8]) -> Option<SseEvent> {
        if raw.is_empty() {
            return self.dispatch_event();
        }

        let line = String::from_utf8_lossy(raw);
        if line.starts_with(':') {
            return None;
        }

        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line.as_ref(), ""),
        };

        match field {
            "event" => {
                self.event_type = value.to_string();
            }
            "data" => {
                self.data_lines.push(value.to_string());
            }
            "id" if !value.contains('\0') => {
                self.last_event_id = value.to_string();
            }
            "retry" => {
                if !value.is_empty()
                    && value.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(ms) = value.parse::<u64>()
                {
                    self.retry = Some(ms);
                }
            }
            _ => {}
        }
        None
    }

    fn dispatch_event(&mut self) -> Option<SseEvent> {
        let event_type = std::mem::take(&mut self.event_type);
        if self.data_lines.is_empty() {
            return None;
        }
        let data = std::mem::take(&mut self.data_lines).join("\n");
        let event = if event_type.is_empty() {
            "message".to_string()
        } else {
            event_type
        };
        let id = if self.last_event_id.is_empty() {
            None
        } else {
            Some(self.last_event_id.clone())
        };
        Some(SseEvent {
            event,
            data,
            id,
            retry: self.retry,
        })
    }
}

/// Incremental WHATWG Server-Sent Events parser.
#[derive(Debug, Default)]
pub struct SseParser {
    scanner: SseLineScanner,
    state: SseEventState,
}

impl SseParser {
    pub fn new() -> Self {
        SseParser::default()
    }

    /// Feeds raw bytes from the stream into the parser, invoking `on_event` for each dispatched
    /// event. If `on_event` returns `true`, parsing stops immediately after that event's line
    /// terminator and returns `(bytes_consumed, true)`.
    pub fn feed<F>(&mut self, bytes: &[u8], mut on_event: F) -> (usize, bool)
    where
        F: FnMut(SseEvent) -> bool,
    {
        let (consumed, stopped) = self.scanner.feed(bytes, |raw| {
            if let Some(event) = self.state.process_line(&raw)
                && on_event(event)
            {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        (consumed, stopped.is_some())
    }
}

/// Parses a complete SSE byte stream into a JSON array of event objects, validating UTF-8 on every
/// complete (line-terminated) line. Incomplete trailing bytes without a line terminator are
/// ignored per WHATWG EventSource (so early stops like `sse-duration` mid-character do not fail).
pub fn parse_events_json_utf8(bytes: &[u8]) -> Result<serde_json::Value, ()> {
    // Validate UTF-8 up to the last complete line terminator (ignoring any unconsumed partial tail).
    let complete_end = bytes
        .iter()
        .rposition(|&b| b == b'\n' || b == b'\r')
        .map_or(0, |pos| pos + 1);
    if std::str::from_utf8(&bytes[..complete_end]).is_err() {
        return Err(());
    }
    Ok(parse_events_json(bytes))
}

/// Parses a complete SSE byte stream into a JSON array of event objects.
fn parse_events_json(bytes: &[u8]) -> serde_json::Value {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    parser.feed(bytes, |event| {
        events.push(event.to_json());
        false
    });
    serde_json::Value::Array(events)
}

/// Returns `true` if evaluating `query` on the collected `events` produces at least one truthy
/// value (i.e. non-empty nodelist with a value other than `false` or `null`).
pub fn is_stop_match(query: &JsonPathQuery, events: &serde_json::Value) -> bool {
    query
        .eval(events)
        .iter()
        .any(|v| !matches!(v, serde_json::Value::Bool(false) | serde_json::Value::Null))
}

/// Returns `true` if a `Content-Type` header value has MIME type `text/event-stream`.
pub fn is_event_stream_value(content_type: &str) -> bool {
    content_type
        .split(';')
        .next()
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
}

/// Returns `true` if the response headers declare a `text/event-stream` content type.
pub fn is_event_stream(headers: &HeaderVec) -> bool {
    headers
        .get_all(CONTENT_TYPE)
        .iter()
        .any(|h| is_event_stream_value(&h.value))
}

/// Validates an SSE stream strictly against common server-side mistakes that browsers silently
/// swallow: invalid UTF-8, `event:` blocks without a `data:` field, unknown fields / missing `:`,
/// invalid `retry:` values, NUL in `id:`, and (when `check_eof` is `true`) unterminated trailing
/// events at EOF.
pub fn validate_strict(bytes: &[u8], check_eof: bool) -> Result<(), String> {
    let mut scanner = SseLineScanner::default();
    let mut line_num: usize = 0;
    let mut event_line: Option<(usize, String)> = None;
    let mut has_data = false;

    let mut check_line = |raw: &[u8]| -> Result<(), String> {
        line_num += 1;
        let line = std::str::from_utf8(raw)
            .map_err(|_| format!("line {line_num}: invalid UTF-8 in SSE stream"))?;

        if line.is_empty() {
            if !has_data && let Some((ev_line, ev_name)) = event_line.take() {
                return Err(format!(
                    "line {ev_line}: event '{ev_name}' without a 'data' field"
                ));
            }
            has_data = false;
            event_line = None;
            return Ok(());
        }

        if line.starts_with(':') {
            return Ok(());
        }

        let Some((field, raw_val)) = line.split_once(':') else {
            return Err(format!("line {line_num}: missing ':' in SSE line '{line}'"));
        };
        let value = raw_val.strip_prefix(' ').unwrap_or(raw_val);

        match field {
            "event" => {
                event_line = Some((line_num, value.to_string()));
            }
            "data" => {
                has_data = true;
            }
            "id" => {
                if value.contains('\0') {
                    return Err(format!("line {line_num}: 'id' field contains NUL byte"));
                }
            }
            "retry" => {
                if value.is_empty()
                    || !value.bytes().all(|b| b.is_ascii_digit())
                    || value.parse::<u64>().is_err()
                {
                    return Err(format!(
                        "line {line_num}: invalid 'retry' value '{value}', expecting non-negative integer"
                    ));
                }
            }
            other => {
                return Err(format!("line {line_num}: unknown SSE field '{other}'"));
            }
        }
        Ok(())
    };

    let (_, err) = scanner.feed(bytes, |raw| match check_line(&raw) {
        Ok(()) => ControlFlow::Continue(()),
        Err(e) => ControlFlow::Break(e),
    });
    if let Some(e) = err {
        return Err(e);
    }

    if check_eof {
        if let Some(remaining) = scanner.take_remaining() {
            check_line(&remaining)?;
        }
        if !has_data && let Some((ev_line, ev_name)) = event_line {
            return Err(format!(
                "line {ev_line}: event '{ev_name}' without a 'data' field"
            ));
        }
        if has_data {
            return Err(
                "unterminated SSE event at end of stream (missing trailing blank line)".to_string(),
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::jsonpath;

    use super::*;

    #[test]
    fn parse_basic_and_multiline_events() {
        let raw = b": keep-alive comment\n\
            id: 1\n\
            data: hello\n\
            data: world\n\
            \n\
            event: custom\n\
            retry: 1500\n\
            data: {\"ok\":true,\"n\":2}\n\
            \n";

        let events = parse_events_json(raw);
        assert_eq!(
            events,
            json!([
                {
                    "event": "message",
                    "data": "hello\nworld",
                    "id": "1"
                },
                {
                    "event": "custom",
                    "data": "{\"ok\":true,\"n\":2}",
                    "data_json": {"ok": true, "n": 2},
                    "id": "1",
                    "retry": 1500
                }
            ])
        );
    }

    #[test]
    fn parse_bom_crlf_and_chunk_boundaries() {
        let raw =
            b"\xEF\xBB\xBFdata: \xE2\x9C\x93\r\n\r\ndata: second\r\revent: done\ndata: [DONE]\n\n";
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        // Feed 1 byte at a time to stress chunk boundaries and split UTF-8 / CRLF.
        for chunk in raw.chunks(1) {
            parser.feed(chunk, |ev| {
                events.push(ev);
                false
            });
        }
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].data, "✓");
        assert_eq!(events[1].data, "second");
        assert_eq!(events[2].event, "done");
        assert_eq!(events[2].data, "[DONE]");
    }

    #[test]
    fn stop_early_consumes_exact_bytes() {
        let raw = b"data: one\r\n\r\ndata: two\r\n\r\n";
        let mut parser = SseParser::new();
        let mut seen = Vec::new();
        let (consumed, stopped) = parser.feed(raw, |ev| {
            seen.push(ev.data);
            true
        });
        assert!(stopped);
        assert_eq!(seen, vec!["one"]);
        assert_eq!(&raw[..consumed], b"data: one\r\n\r\n");
    }

    #[test]
    fn stop_match_truthiness_and_sequences() {
        let q_done = jsonpath::parse("$[?@.event == 'done']").unwrap();
        let q_seq = jsonpath::parse("$[?count($[?@.data_json.kind == 'delta']) >= 2]").unwrap();
        let q_bool = jsonpath::parse("$[-1].data_json.done").unwrap();

        let ev1 = json!([
            {"event": "message", "data": "{\"kind\":\"delta\",\"done\":false}", "data_json": {"kind": "delta", "done": false}}
        ]);
        assert!(!is_stop_match(&q_done, &ev1));
        assert!(!is_stop_match(&q_seq, &ev1));
        assert!(!is_stop_match(&q_bool, &ev1));

        let ev2 = json!([
            {"event": "message", "data": "{\"kind\":\"delta\",\"done\":false}", "data_json": {"kind": "delta", "done": false}},
            {"event": "done", "data": "{\"kind\":\"delta\",\"done\":true}", "data_json": {"kind": "delta", "done": true}}
        ]);
        assert!(is_stop_match(&q_done, &ev2));
        assert!(is_stop_match(&q_seq, &ev2));
        assert!(is_stop_match(&q_bool, &ev2));
    }

    #[test]
    fn ignores_invalid_retry_and_nul_id() {
        let raw = b"id: a\0b\nretry: abc\ndata: hi\n\n";
        let events = parse_events_json(raw);
        assert_eq!(events, json!([{"event": "message", "data": "hi"}]));
    }

    #[test]
    fn validate_strict_accepts_well_formed_and_rejects_bugs() {
        assert!(
            validate_strict(
                b": keep-alive\n\nretry: 3000\n\ndata:\n\nevent: done\ndata: ok\n\n",
                true
            )
            .is_ok()
        );
        assert!(
            validate_strict(b"event: heartbeat\n\n", true)
                .unwrap_err()
                .contains("without a 'data' field")
        );
        assert!(
            validate_strict(b"evnet: done\ndata: ok\n\n", true)
                .unwrap_err()
                .contains("unknown SSE field 'evnet'")
        );
        assert!(
            validate_strict(b"not-a-field\n\n", true)
                .unwrap_err()
                .contains("missing ':'")
        );
        assert!(
            validate_strict(b"retry: 5s\ndata: ok\n\n", true)
                .unwrap_err()
                .contains("invalid 'retry'")
        );
        assert!(
            validate_strict(b"id: a\0b\ndata: ok\n\n", true)
                .unwrap_err()
                .contains("NUL")
        );
        assert!(
            validate_strict(b"data: trailing\n", true)
                .unwrap_err()
                .contains("unterminated SSE event")
        );
        // Stopped early mid-stream: incomplete trailing line/event is allowed.
        assert!(validate_strict(b"data: one\n\ndata: partial", false).is_ok());
        assert!(validate_strict(b"data: one\n\ndata: \xE2\x9C", false).is_ok());
        // Additional strict edge cases: invalid UTF-8, empty retry, retry overflow, EOF no newline.
        assert!(
            validate_strict(b"data: \xFF\n\n", true)
                .unwrap_err()
                .contains("invalid UTF-8")
        );
        assert!(
            validate_strict(b"retry:\ndata: ok\n\n", true)
                .unwrap_err()
                .contains("invalid 'retry'")
        );
        assert!(
            validate_strict(b"retry: 999999999999999999999999999\ndata: ok\n\n", true)
                .unwrap_err()
                .contains("invalid 'retry'")
        );
        assert!(
            validate_strict(b"data: no-newline", true)
                .unwrap_err()
                .contains("unterminated SSE event")
        );
    }

    #[test]
    fn whatwg_edge_cases_id_reset_spaces_and_utf8_tail() {
        // id persists across non-data block, id: resets last_event_id, double space keeps 2nd space,
        // empty data: dispatches empty string.
        let raw = b"id: 10\n\ndata:  indented\n\nid:\ndata:\n\n";
        let events = parse_events_json_utf8(raw).unwrap();
        assert_eq!(
            events,
            json!([
                {"event": "message", "data": " indented", "id": "10"},
                {"event": "message", "data": ""}
            ])
        );
        // Truncated UTF-8 in unconsumed tail is tolerated by parse_events_json_utf8.
        let truncated = b"data: ok\n\ndata: \xE2\x9C";
        assert_eq!(
            parse_events_json_utf8(truncated).unwrap(),
            json!([{"event": "message", "data": "ok"}])
        );
        // Invalid UTF-8 in a complete line fails parse_events_json_utf8.
        assert!(parse_events_json_utf8(b"data: \xFF\xFE\n\n").is_err());

        // Standalone retry block persists to subsequent events until overwritten.
        let retry_raw = b"retry: 1000\n\ndata: hello\n\ndata: world\n\nretry: 2000\ndata: next\n\n";
        assert_eq!(
            parse_events_json_utf8(retry_raw).unwrap(),
            json!([
                {"event": "message", "data": "hello", "retry": 1000},
                {"event": "message", "data": "world", "retry": 1000},
                {"event": "message", "data": "next", "retry": 2000}
            ])
        );

        // MIME helper checks.
        assert!(is_event_stream_value("text/event-stream"));
        assert!(is_event_stream_value("TEXT/EVENT-STREAM; charset=utf-8"));
        assert!(!is_event_stream_value("application/json"));
    }
}
