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
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use hurl::runner::{self, RunnerOptionsBuilder, VariableSet};
use hurl::util::logger::LoggerOptionsBuilder;

fn spawn_sse_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    return;
                }
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_string();

                let mut accept_header = String::new();
                let mut last_event_id = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("accept") {
                            accept_header = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("last-event-id") {
                            last_event_id = v.trim().to_string();
                        }
                    }
                }

                let mut writer = stream;
                match path.as_str() {
                    "/finite" => {
                        let body = format!(
                            ": keep-alive\n\
                             id: 41\n\
                             data: {{\"token\":\"Hello\",\"accept\":\"{accept_header}\"}}\n\n\
                             data: line1\n\
                             data: line2\n\n\
                             id: 42\n\
                             event: done\n\
                             data: [DONE]\n\n"
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: text/event-stream; charset=utf-8\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    "/resume" => {
                        let body = format!("{{\"replayed_from\":\"{last_event_id}\"}}");
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: application/json\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    "/infinite" => {
                        let headers = "HTTP/1.1 200 OK\r\n\
                                       Content-Type: text/event-stream\r\n\
                                       Cache-Control: no-cache\r\n\
                                       Connection: close\r\n\r\n";
                        if writer.write_all(headers.as_bytes()).is_err() {
                            return;
                        }
                        for n in 1u64..1000 {
                            let msg = format!(
                                "id: {n}\nevent: delta\ndata: {{\"kind\":\"delta\",\"n\":{n}}}\n\n"
                            );
                            if writer.write_all(msg.as_bytes()).is_err() || writer.flush().is_err()
                            {
                                break;
                            }
                            thread::sleep(Duration::from_millis(15));
                        }
                    }
                    "/silent" => {
                        let headers = "HTTP/1.1 200 OK\r\n\
                                       Content-Type: text/event-stream\r\n\
                                       Connection: close\r\n\r\n\
                                       data: first\n\n";
                        if writer.write_all(headers.as_bytes()).is_ok() && writer.flush().is_ok() {
                            thread::sleep(Duration::from_secs(10));
                        }
                    }
                    "/unauthorized" => {
                        let body = r#"{"error":"unauthorized"}"#;
                        let resp = format!(
                            "HTTP/1.1 401 Unauthorized\r\n\
                             Content-Type: application/json\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    "/invalid-utf8" => {
                        let body: &[u8] = b"data: \xFF\xFE\n\n";
                        let head = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: text/event-stream\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = writer.write_all(head.as_bytes());
                        let _ = writer.write_all(body);
                    }
                    "/event-no-data" => {
                        let body = "event: heartbeat\n\ndata: ok\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: text/event-stream\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    "/unterminated" => {
                        let body = "data: ok\n\ndata: forgot-blank-line\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: text/event-stream\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    "/gzip-sse" => {
                        let raw = b"id: 1\ndata: {\"msg\":\"compressed\"}\n\n";
                        let mut encoder = libflate::gzip::Encoder::new(Vec::new()).unwrap();
                        encoder.write_all(raw).unwrap();
                        let gz = encoder.finish().into_result().unwrap();
                        let head = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: text/event-stream\r\n\
                             Content-Encoding: gzip\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n",
                            gz.len()
                        );
                        let _ = writer.write_all(head.as_bytes());
                        let _ = writer.write_all(&gz);
                    }
                    "/slow-json" => {
                        let body = r#"{"slow":true}"#;
                        let head = format!(
                            "HTTP/1.1 200 OK\r\n\
                             Content-Type: application/json\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = writer.write_all(head.as_bytes());
                        let _ = writer.flush();
                        thread::sleep(Duration::from_millis(250));
                        let _ = writer.write_all(body.as_bytes());
                    }
                    "/redirect-to-finite" => {
                        let resp = "HTTP/1.1 302 Found\r\n\
                                    Location: /finite\r\n\
                                    Content-Length: 0\r\n\
                                    Connection: close\r\n\r\n";
                        let _ = writer.write_all(resp.as_bytes());
                    }
                    _ => {
                        let _ = writer
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                    }
                }
            });
        }
    });
    addr
}

#[test]
fn sse_end_to_end() {
    let addr = spawn_sse_server();
    let base = format!("http://{addr}");

    // 1. Finite SSE stream, auto Accept header, data_json, captures, and Last-Event-ID chaining.
    let hurl_src = format!(
        r#"
GET {base}/finite
[Options]
sse: true
HTTP 200
[Captures]
last_id: sse "$[-1].id"
first_token: sse "$[0].data_json.token"
[Asserts]
header "Content-Type" startsWith "text/event-stream"
sse "$" count == 3
sse "$[0].data_json.accept" == "text/event-stream"
sse "$[0].data_json.token" == "Hello"
sse "$[1].data" == "line1\nline2"
sse "$[-1].event" == "done"
sse "$[-1].data" == "[DONE]"
sse "$[*].event" includes "done"

GET {base}/resume
Last-Event-ID: {{{{last_id}}}}
HTTP 200
[Asserts]
jsonpath "$.replayed_from" == "42"
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(res.success, "finite+chain failed: {:?}", res.errors());

    // 2. Infinite stream stopped cleanly after 2 events via sse-stop index selector `$[1]`.
    let hurl_src = format!(
        r#"
GET {base}/infinite
[Options]
sse-stop: "$[1]"
HTTP 200
[Asserts]
sse "$" count == 2
sse "$[0].data_json.n" == 1
sse "$[1].data_json.n" == 2
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(res.success, "sse-stop index failed: {:?}", res.errors());

    // 3. Infinite stream stopped cleanly by sse-stop sequence JSONPath over all collected events.
    let hurl_src = format!(
        r#"
GET {base}/infinite
[Options]
sse-stop: "$[?count($[?@.data_json.kind == 'delta']) >= 3]"
HTTP 200
[Asserts]
sse "$" count == 3
sse "$[-1].data_json.n" == 3
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(res.success, "sse-stop sequence failed: {:?}", res.errors());

    // 4. Silent infinite stream stopped cleanly by sse-duration without failing as timeout.
    let hurl_src = format!(
        r#"
GET {base}/silent
[Options]
sse-duration: 250ms
HTTP 200
[Asserts]
sse "$" count == 1
sse "$[0].data" == "first"
"#
    );
    let t0 = Instant::now();
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(res.success, "sse-duration failed: {:?}", res.errors());
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "sse-duration took too long: {:?}",
        t0.elapsed()
    );

    // 5. Non-SSE 401 JSON response fallback still works with sse: true.
    let hurl_src = format!(
        r#"
GET {base}/unauthorized
[Options]
sse: true
HTTP 401
[Asserts]
jsonpath "$.error" == "unauthorized"
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(
        res.success,
        "non-SSE 401 fallback failed: {:?}",
        res.errors()
    );

    // 6. Invalid sse-stop JSONPath fails fast.
    let hurl_src = format!(
        r#"
GET {base}/infinite
[Options]
sse-stop: "$[invalid"
HTTP 200
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(!res.success, "invalid sse-stop should fail");

    // 7. Invalid UTF-8 in SSE stream fails sse query with InvalidDecoding.
    let hurl_src = format!(
        r#"
GET {base}/invalid-utf8
[Options]
sse: true
HTTP 200
[Asserts]
sse "$" count == 1
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(!res.success, "invalid UTF-8 SSE should fail");

    // 8. sse-strict passes on well-formed finite stream & early-stopped infinite stream.
    let hurl_src = format!(
        r#"
GET {base}/finite
[Options]
sse-strict: true
HTTP 200
[Asserts]
sse "$" count == 3

GET {base}/silent
[Options]
sse-strict: true
sse-duration: 150ms
HTTP 200
[Asserts]
sse "$" count == 1
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(
        res.success,
        "sse-strict valid cases failed: {:?}",
        res.errors()
    );

    // 9. sse-strict catches `event:` without `data:` and unterminated event at EOF.
    for path in ["/event-no-data", "/unterminated"] {
        let hurl_src = format!(
            r#"
GET {base}{path}
[Options]
sse-strict: true
HTTP 200
"#
        );
        let res = runner::run(
            &hurl_src,
            None,
            &RunnerOptionsBuilder::new().build(),
            &VariableSet::new(),
            &LoggerOptionsBuilder::new().build(),
        )
        .unwrap();
        assert!(!res.success, "sse-strict should have failed for {path}");
    }

    // 10. Compressed SSE (`Content-Encoding: gzip`) works cleanly with sse query and sse-strict.
    let hurl_src = format!(
        r#"
GET {base}/gzip-sse
[Options]
compressed: true
sse-strict: true
HTTP 200
[Asserts]
sse "$" count == 1
sse "$[0].data_json.msg" == "compressed"
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(res.success, "gzip SSE failed: {:?}", res.errors());

    // 10b. Compressed SSE with sse-stop or sse-duration fails fast instead of hanging.
    for opt in ["sse-stop: \"$[0]\"", "sse-duration: 500ms"] {
        let hurl_src = format!(
            r#"
GET {base}/gzip-sse
[Options]
compressed: true
{opt}
HTTP 200
"#
        );
        let res = runner::run(
            &hurl_src,
            None,
            &RunnerOptionsBuilder::new().build(),
            &VariableSet::new(),
            &LoggerOptionsBuilder::new().build(),
        )
        .unwrap();
        assert!(!res.success, "compressed SSE with {opt} should fail fast");
    }

    // 11. Global sse-duration does NOT abort or truncate a slow non-SSE JSON response.
    let hurl_src = format!(
        r#"
GET {base}/slow-json
HTTP 200
[Asserts]
jsonpath "$.slow" == true
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new()
            .sse_duration(Some(Duration::from_millis(100)))
            .build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(
        res.success,
        "slow non-SSE with sse-duration failed: {:?}",
        res.errors()
    );

    // 12. Redirect (`location: true`) into SSE endpoint + no-jsonpath-coercion.
    let hurl_src = format!(
        r#"
GET {base}/redirect-to-finite
[Options]
location: true
sse: true
no-jsonpath-coercion: true
HTTP 200
[Asserts]
sse "$[0].data_json.token" isList
sse "$[0].data_json.token" count == 1
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(
        res.success,
        "redirect+no-coercion failed: {:?}",
        res.errors()
    );

    // 13. `[Options] sse: false` disables global `--sse-strict`.
    let hurl_src = format!(
        r#"
GET {base}/event-no-data
[Options]
sse: false
HTTP 200
"#
    );
    let res = runner::run(
        &hurl_src,
        None,
        &RunnerOptionsBuilder::new().sse_strict(true).build(),
        &VariableSet::new(),
        &LoggerOptionsBuilder::new().build(),
    )
    .unwrap();
    assert!(
        res.success,
        "sse: false should disable global sse-strict: {:?}",
        res.errors()
    );

    // 14. CLI smoke tests: upfront validation exit code 1, and no double-print with --sse.
    let hurl_bin = env!("CARGO_BIN_EXE_hurl");
    let bad_stop = Command::new(hurl_bin)
        .args(["--sse-stop", "$[bad"])
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert_eq!(bad_stop.status.code(), Some(1));

    let mut child = Command::new(hurl_bin)
        .args(["--sse"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(format!("GET {base}/finite\n").as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let stdout_str = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        stdout_str.matches("data: [DONE]").count(),
        1,
        "live stdout should not duplicate body: {stdout_str}"
    );
}
