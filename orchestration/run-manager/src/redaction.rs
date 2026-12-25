//! Sanitize free text and structured data before they enter a run record.
use base64::{engine::general_purpose::STANDARD, Engine};
use orchestration_contract::event::{EventPayload, RunEvent};
use orchestration_contract::run::RunResult;
use serde_json::Value;

use crate::limits::Limits;

pub(crate) const HIDDEN: &str = "[REDACTED]";

fn secret_field(name: &str) -> bool {
    let normalized = name.to_ascii_lowercase().replace('-', "_");
    [
        "authorization",
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "apikey",
        "private_key",
        "privatekey",
        "accesstoken",
        "authtoken",
        "clientsecret",
        "credentials",
        "access_key",
        "accesskey",
        "credential",
    ]
    .iter()
    .any(|field| {
        normalized == *field
            || normalized
                .strip_suffix(field)
                .is_some_and(|prefix| prefix.ends_with('_'))
    })
}

fn value_end(value: &str) -> usize {
    if value.starts_with(HIDDEN) {
        return HIDDEN.len();
    }
    if let Some(quote @ ('"' | '\'')) = value.chars().next() {
        let mut escaped = false;
        for (offset, ch) in value[1..].char_indices() {
            if ch == quote && !escaped {
                return offset + 1;
            }
            escaped = ch == '\\' && !escaped;
        }
        return value.find('\n').unwrap_or(value.len());
    }
    value
        .find(|ch: char| ch.is_whitespace() || ",;&}\"'".contains(ch))
        .unwrap_or(value.len())
}

pub(crate) fn text(input: String, secrets: &[String]) -> String {
    text_with_pem(input, secrets, &mut None, false)
}

fn text_with_pem(
    input: String,
    secrets: &[String],
    pem_end: &mut Option<String>,
    whole_pem: bool,
) -> String {
    let mut spans = Vec::new();
    let lower = input.to_ascii_lowercase();
    for (at, _) in input.match_indices(['=', ':']) {
        let key = input[..at]
            .trim_end_matches(|ch: char| matches!(ch, ' ' | '\t' | '"' | '\'' | '\\'))
            .rsplit(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_' && ch != '-')
            .next()
            .unwrap_or("");
        if !secret_field(key)
            || ["max_token", "max_tokens"]
                .iter()
                .any(|name| key.eq_ignore_ascii_case(name))
        {
            continue;
        }
        let value = input[at + 1..].trim_start_matches([' ', '\t']);
        let mut start = input.len() - value.len();
        if key.to_ascii_lowercase().ends_with("authorization") {
            if let Some((scheme, rest)) = value.split_once(' ') {
                if ["bearer", "basic"]
                    .iter()
                    .any(|s| scheme.eq_ignore_ascii_case(s))
                {
                    start = input.len() - rest.trim_start_matches([' ', '\t']).len();
                }
            }
        }
        let end = start + value_end(&input[start..]);
        if matches!(input.as_bytes().get(start), Some(b'"' | b'\'')) {
            start += 1;
        }
        if end > start && &input[start..end] != HIDDEN {
            spans.push((start, end));
        }
    }
    for (at, _) in input.match_indices("://") {
        let start = at + 3;
        let authority = input[start..]
            .split(|ch: char| "/?#\"'".contains(ch) || ch.is_whitespace())
            .next()
            .unwrap_or("");
        if let Some((userinfo, _)) = authority.rsplit_once('@') {
            if userinfo.contains(':') {
                spans.push((start, start + userinfo.len()));
            }
        }
    }
    let mut cursor = 0;
    while cursor < input.len() {
        if let Some(marker) = pem_end.as_ref() {
            let close = lower[cursor..].find(marker).map(|offset| cursor + offset);
            let end = match close {
                Some(at) if whole_pem => at + marker.len(),
                _ => close.unwrap_or(input.len()),
            };
            let body = &input[cursor..end];
            let start = cursor + body.len() - body.trim_start_matches(['\r', '\n']).len();
            let inner = body.trim_matches(['\r', '\n']);
            if !inner.is_empty() {
                spans.push((start, start + inner.len()));
            }
            let Some(close) = close else { break };
            cursor = close + marker.len();
            *pem_end = None;
        } else {
            let Some((begin, kind, content)) = lower[cursor..]
                .match_indices("-----begin ")
                .find_map(|(at, prefix)| {
                    let (kind, content) =
                        lower[cursor + at + prefix.len()..].split_once("-----")?;
                    (kind.ends_with("private key") && !kind.contains('\n')).then_some((
                        cursor + at,
                        kind,
                        content,
                    ))
                })
            else {
                break;
            };
            cursor = if whole_pem {
                begin
            } else {
                input.len() - content.len()
            };
            *pem_end = Some(format!("-----end {kind}-----"));
        }
    }
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        spans.extend(
            input
                .match_indices(secret)
                .map(|(start, value)| (start, start + value.len())),
        );
    }
    if spans.is_empty() {
        return input;
    }
    spans.sort_unstable();
    let mut output = String::with_capacity(input.len());
    let mut end = 0;
    for (start, stop) in spans {
        if start >= end {
            output.push_str(&input[end..start]);
            output.push_str(HIDDEN);
        }
        end = end.max(stop);
    }
    output.push_str(&input[end..]);
    output
}

/// Preserve undecided lines for literal secrets and keep PEM state across writes.
#[derive(Default)]
pub(crate) struct Stream {
    pending: Vec<u8>,
    pem_end: Option<String>,
    skip_lines: usize,
}

impl Stream {
    // Keep just enough overlap to recognize a PEM terminator split across reads.
    fn retain_pem_suffix(&mut self) {
        let keep = self.pem_end.as_ref().map_or(0, |marker| marker.len() - 1);
        self.pending
            .drain(..self.pending.len().saturating_sub(keep));
    }

    /// Bound unfinished lines separately from the already redacted output.
    pub(crate) fn push_bounded(
        &mut self,
        mut bytes: &[u8],
        secrets: &[String],
        limit: usize,
    ) -> (String, bool) {
        let finished = bytes.is_empty();
        while self.skip_lines > 0 {
            let newline = bytes.iter().position(|&b| b == b'\n');
            if let Some(marker) = &self.pem_end {
                self.pending
                    .extend_from_slice(&bytes[..newline.unwrap_or(bytes.len())]);
                if self
                    .pending
                    .windows(marker.len())
                    .any(|w| w.eq_ignore_ascii_case(marker.as_bytes()))
                {
                    self.pem_end = None;
                }
                self.retain_pem_suffix();
            }
            let Some(end) = newline else {
                return (String::new(), true);
            };
            self.pending.clear();
            bytes = &bytes[end + 1..];
            self.skip_lines -= 1;
        }
        let safe = self.push(bytes, secrets, finished);
        if self.pending.len() <= limit {
            return (safe, false);
        }
        // Plain output can roll forward. Never detach a value from a field
        // name, a PEM boundary or the beginning of a configured credential.
        let excess = self.pending.len() - limit;
        if secrets.is_empty() && !self.pending.iter().any(|b| b"=:-".contains(b)) {
            self.pending.drain(..excess);
        } else {
            // Track PEM state but withhold the rest of this line, including
            // any following lines that can belong to a multiline credential.
            let line = String::from_utf8_lossy(&self.pending).into_owned();
            text_with_pem(line, secrets, &mut self.pem_end, true);
            self.retain_pem_suffix();
            self.skip_lines = 1 + secrets
                .iter()
                .map(|s| s.matches('\n').count())
                .max()
                .unwrap_or(0);
        }
        (safe, true)
    }

    pub(crate) fn push(&mut self, bytes: &[u8], secrets: &[String], finished: bool) -> String {
        self.pending.extend_from_slice(bytes);
        let mut ready = self.pending.len();
        if !finished {
            ready = line_start(&self.pending);
            loop {
                let mut safe = ready;
                for secret in secrets {
                    for (newline, _) in secret.match_indices('\n') {
                        let prefix = &secret.as_bytes()[..=newline];
                        if prefix.len() < secret.len() && self.pending[..ready].ends_with(prefix) {
                            // Keep the whole line so field and PEM markers are intact.
                            safe = safe.min(line_start(&self.pending[..ready - prefix.len()]));
                        }
                    }
                }
                if safe == ready {
                    break;
                }
                ready = safe;
            }
        }
        let input = String::from_utf8_lossy(&self.pending[..ready]).into_owned();
        self.pending.drain(..ready);
        // Diagnostics can be embedded in JSON and redacted again by the ledger.
        text_with_pem(input, secrets, &mut self.pem_end, true)
    }
}

#[test]
fn skipped_pem_terminator_restores_diagnostics_after_an_oversized_line() {
    let mut stream = Stream::default();
    let (first, truncated) =
        stream.push_bounded(b"-----BEGIN PRIVATE KEY-----secret-----En", &[], 32);
    assert!(truncated && first.is_empty());
    let (middle, _) = stream.push_bounded(b"D PRIVATE", &[], 32);
    assert!(middle.is_empty());
    let (tail, _) = stream.push_bounded(b" KEY-----\nfilter failed\n", &[], 32);
    assert_eq!(tail, "filter failed\n");
}

fn line_start(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |at| at + 1)
}

pub(crate) fn value(data: &mut Value, secrets: &[String]) {
    match data {
        Value::String(s) => *s = text(std::mem::take(s), secrets),
        Value::Array(items) => items.iter_mut().for_each(|item| value(item, secrets)),
        Value::Object(fields) => {
            for (key, mut item) in std::mem::take(fields) {
                if secret_field(&key) && (item.is_string() || item.is_array() || item.is_object()) {
                    item = Value::String(HIDDEN.into());
                } else if key.ends_with("_base64") {
                    if let Some(encoded) = item.as_str() {
                        let cleaned = match STANDARD.decode(encoded) {
                            Ok(bytes) => {
                                let decoded = String::from_utf8_lossy(&bytes);
                                let safe = text(decoded.to_string(), secrets);
                                (safe != decoded).then(|| STANDARD.encode(safe))
                            }
                            Err(_) => Some(STANDARD.encode(HIDDEN)),
                        };
                        if let Some(cleaned) = cleaned {
                            item = Value::String(cleaned);
                        }
                    }
                } else {
                    value(&mut item, secrets);
                }
                fields.insert(text(key, secrets), item);
            }
        }
        _ => {}
    }
}

pub(crate) fn payload(event: EventPayload, secrets: &[String]) -> crate::Result<EventPayload> {
    // Metric names belong to the producer. A numeric score named "token"
    // must keep its wire type after its identifying text has been scrubbed.
    if let EventPayload::Score {
        node_id,
        metrics,
        evaluation_version,
    } = event
    {
        return Ok(EventPayload::Score {
            node_id: text(node_id, secrets),
            metrics: metrics
                .into_iter()
                .map(|(key, score)| (text(key, secrets), score))
                .collect(),
            evaluation_version: text(evaluation_version, secrets),
        });
    }
    let mut data = serde_json::to_value(event)?;
    value(&mut data, secrets);
    Ok(serde_json::from_value(data)?)
}

pub(crate) fn excerpt(event: &mut EventPayload) {
    let EventPayload::Extension {
        namespace,
        name,
        data,
        ..
    } = event
    else {
        return;
    };
    let managed = orchestration_contract::algorithm(namespace).is_some();
    let fields: &[&str] = match name.as_str() {
        "turn_step" if namespace == "agent" => {
            &["tool", "args_excerpt", "output_excerpt", "text_excerpt"]
        }
        "author_round" if managed => &["reason", "revision_diff"],
        "branch_message" if managed => &["summary", "query"],
        "evaluation" if managed => &["feedback"],
        "evaluation_failed" | "retry" if managed => &["reason"],
        "turn_failed" if managed => &["reason", "partial_output"],
        _ => return,
    };
    let limit = Limits::mcts_detail_max_bytes();
    let mut truncated = false;
    for &field in fields {
        if let Some(Value::String(text)) = data.get_mut(field) {
            truncated |= truncate(text, limit);
        }
    }
    if let Some(checks) = data.get_mut("checks").and_then(Value::as_array_mut) {
        let mut remaining = limit;
        checks.retain_mut(|check| {
            let Some(Value::String(line)) = check.get_mut("line") else {
                return true;
            };
            if remaining == 0 {
                truncated = true;
                return false;
            }
            truncated |= truncate(line, remaining);
            remaining -= line.len();
            true
        });
    }
    if truncated {
        data["truncated"] = Value::Bool(true);
    }
}

fn truncate(text: &mut String, limit: usize) -> bool {
    if text.len() <= limit {
        return false;
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    true
}

pub(crate) fn stored_event(raw: &str, secrets: &[String]) -> crate::Result<RunEvent> {
    let mut row: RunEvent = serde_json::from_str(raw)?;
    row.event = payload(row.event, secrets)?;
    Ok(row)
}

pub(crate) fn result_fields(result: &mut RunResult, secrets: &[String]) {
    for file in result.changed_files.iter_mut().flatten() {
        file.path = text(std::mem::take(&mut file.path), secrets);
    }
    for field in [
        &mut result.summary,
        &mut result.answer,
        &mut result.stop_reason,
    ]
    .into_iter()
    .chain(&mut result.limitations)
    {
        *field = text(std::mem::take(field), secrets);
    }
}
