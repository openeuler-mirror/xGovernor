//! Read-only projection of durable run events for terminal and MCP observers.
use crate::display::Settings;
pub use crate::display::REFRESH;
use crate::{RunClient, MAX_PAGE_SIZE};
use chrono::{DateTime, Utc};
use orchestration_contract::{
    event::{EventPayload, RunEvent},
    run::{PatchView, RunStatus, StatusRequest, StatusResponse},
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

#[derive(Default, serde::Deserialize, Serialize)]
pub struct Follow {
    cursor: u64,
    phase: Option<RunStatus>,
    round: Option<i64>,
    tokens: Option<u64>,
    first: Option<i64>,
    last: Option<i64>,
    #[serde(skip)]
    tail: VecDeque<String>,
    active: BTreeMap<String, String>,
    scores: BTreeMap<String, (String, f64)>,
    revision: Option<i64>,
    #[serde(skip)]
    latest: Option<(u64, String)>,
    selected: Vec<String>,
}

#[derive(Serialize)]
pub struct Update {
    pub text: String,
    pub state: String,
    pub frame: String,
    pub finished: Option<String>,
    pub has_more: bool,
    pub rows: Vec<String>,
    pub height: usize,
    pub width: usize,
    #[serde(skip)]
    pub details: Vec<String>,
    pub next_sequence: u64,
    pub terminal: bool,
}

fn field(value: &Value) -> String {
    match value {
        Value::Null => "—".into(),
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    }
}

fn extension(name: &str, data: &Value) -> Option<String> {
    let node = data["node_id"].as_str().unwrap_or("");
    if name == "plugin.progress" {
        return data["summary"].as_str().map(str::to_owned);
    }
    if name.starts_with("plugin.") {
        return None;
    }
    let mut parts = vec![name.to_owned(), node.to_owned()];
    for (key, value) in data.as_object()? {
        if key != "node_id" && key != "tokens" {
            parts.push(format!("{key}={}", field(value)));
        }
    }
    Some(parts.join(" "))
}

impl Follow {
    pub fn consume(&mut self, row: RunEvent) -> Option<String> {
        self.cursor = row.sequence;
        if let Ok(time) = row.timestamp.parse::<DateTime<Utc>>() {
            self.first.get_or_insert(time.timestamp_millis());
            self.last = Some(time.timestamp_millis());
        }
        let business = !matches!(&row.event, EventPayload::Extension { name, .. } if name.starts_with("plugin."));
        let text = match row.event {
            EventPayload::Lifecycle {
                status, summary, ..
            } => {
                self.phase = Some(status);
                format!("{status:?} {summary}")
            }
            EventPayload::Node {
                node_id,
                status,
                role,
                ..
            } => {
                if matches!(status.as_str(), "running" | "pending" | "retrying") {
                    self.active.insert(node_id.clone(), status.clone());
                } else {
                    self.active.remove(&node_id);
                }
                format!("{role} {node_id} {status}")
            }
            EventPayload::Score {
                node_id,
                metrics,
                evaluation_version,
            } => {
                let display =
                    if let Some(score) = metrics.get("score").or_else(|| metrics.values().next()) {
                        self.scores
                            .insert(node_id.clone(), (evaluation_version.clone(), *score));
                        score.to_string()
                    } else {
                        self.scores.remove(&node_id);
                        "—".into()
                    };
                format!("{node_id} score={display} ({evaluation_version})")
            }
            EventPayload::Selection {
                candidate_ids,
                reason,
            } => {
                self.selected = candidate_ids;
                format!("选中 {} · {reason}", self.selected.join(", "))
            }
            EventPayload::Extension {
                namespace,
                name,
                data,
                ..
            } if namespace == "mcts" => {
                if let Some(tokens) = data["tokens"].as_u64() {
                    self.tokens = Some(self.tokens.unwrap_or(0).max(tokens));
                }
                if name == "parent_choice" {
                    self.round = data["round"].as_i64();
                }
                let node = data["node_id"].as_str().unwrap_or("");
                if name == "oracle" && node == "author" {
                    self.revision = data["revision"].as_i64();
                } else if name == "author_round" {
                    if data["phase"] == "started" {
                        self.active.insert(node.into(), "出题".into());
                    } else {
                        self.active.remove(node);
                        if let Some(revision) = data["revision"].as_i64() {
                            self.revision = Some(revision);
                        }
                    }
                } else if name == "node_stage" {
                    if data["stage"] == "fork_failed" {
                        self.active.remove(node);
                    } else if let Some(stage) = data["stage"].as_str() {
                        self.active.insert(node.into(), stage.into());
                    }
                } else if name == "evaluation" && data["purpose"] == "parent_retest" {
                    if let (Some(score), Some(version)) =
                        (data["score"].as_f64(), data["revision"].as_i64())
                    {
                        self.scores
                            .insert(node.into(), (format!("oracle-v{version}"), score));
                    }
                }
                extension(&name, &data)?
            }
            _ => return None,
        };
        let line = printable(&text);
        if business {
            self.latest = Some((row.sequence, line.clone()));
        }
        Some(format!("#{} {line}", row.sequence))
    }

    fn current(&self, page: &StatusResponse, terminal: bool) -> String {
        let active = self
            .active
            .iter()
            .map(|(id, stage)| format!("{id}({stage})"))
            .collect::<Vec<_>>();
        let suffix = self.revision.map(|v| format!("oracle-v{v}"));
        let best = self
            .scores
            .iter()
            .filter(|(_, (v, _))| {
                suffix.as_ref().is_none_or(|s| {
                    v.rsplit(':')
                        .next()
                        .is_some_and(|tail| tail == s || Some(tail) == s.strip_prefix("oracle-v"))
                })
            })
            .max_by(|(left_id, (_, left)), (right_id, (_, right))| {
                left.total_cmp(right).then_with(|| right_id.cmp(left_id))
            })
            .map(|(id, (version, score))| format!("{score} {id} ({version})"))
            .unwrap_or_else(|| "—".into());
        let phase = self
            .phase
            .or_else(|| (!page.has_more).then_some(page.run.status))
            .map(|phase| format!("{phase:?}"))
            .unwrap_or_else(|| "—".into());
        let elapsed = self
            .first
            .zip(if page.has_more || terminal {
                self.last
            } else {
                Some(Utc::now().timestamp_millis())
            })
            .map(|(start, end)| {
                format!(
                    "{}s",
                    std::time::Duration::from_millis(end.saturating_sub(start).max(0) as u64)
                        .as_secs()
                )
            })
            .unwrap_or_else(|| "—".into());
        format!(
            "当前 · 阶段 {phase} · 轮次 {} · 活跃 {} · 出题版本 {} · 最高分 {best} · 用时 {elapsed} · token {}",
            self.round.map(|r| r.to_string()).unwrap_or_else(|| "—".into()),
            if terminal || active.is_empty() {
                "无".into()
            } else {
                active.join(", ")
            },
            self.revision
                .map(|v| format!("v{v}"))
                .unwrap_or_else(|| "—".into()),
            self.tokens.map(|v| v.to_string()).unwrap_or_else(|| "—".into())
        )
    }

    fn project(
        &mut self,
        page: &StatusResponse,
        after: Option<u64>,
        settings: &Settings,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        for row in &page.events {
            let fresh = after.is_some_and(|cursor| row.sequence > cursor);
            if let Some(line) = self.consume(row.clone()) {
                for physical in settings.rows(&line) {
                    self.tail.push_back(physical);
                    if self.tail.len() > settings.height {
                        self.tail.pop_front();
                    }
                }
                if fresh {
                    lines.push(line);
                }
            }
        }
        lines
    }

    fn render(
        &self,
        page: &StatusResponse,
        after: Option<u64>,
        details: Vec<String>,
        settings: &Settings,
    ) -> Update {
        let terminal = !page.has_more
            && matches!(
                page.run.status,
                RunStatus::Completed
                    | RunStatus::Cancelled
                    | RunStatus::Interrupted
                    | RunStatus::Failed
            );
        let state = printable(&self.current(page, terminal)).replace('\n', " ");
        let finished = terminal.then(|| printable(&finish(page, &self.selected)));
        let frame = settings.frame(&state, &self.tail);
        let mut lines = details.clone();
        if after.is_none() {
            if let Some((seq, line)) = &self.latest {
                lines.push(format!("历史 #{seq} {line}"));
            }
        }
        if after.is_none() || !lines.is_empty() || terminal {
            lines.push(state.clone());
        }
        lines.extend(finished.iter().cloned());
        Update {
            text: lines.join("\n"),
            frame,
            state,
            rows: if after.is_none() {
                self.tail.iter().cloned().collect()
            } else {
                details
                    .iter()
                    .flat_map(|line| settings.rows(line))
                    .collect()
            },
            height: settings.height,
            width: settings.width,
            details,
            finished,
            next_sequence: self.cursor,
            terminal,
            has_more: page.has_more,
        }
    }

    /// Rebuild only the visible rows in the reader's own layout.
    pub fn prepend_history(&mut self, row: RunEvent, settings: &Settings) -> bool {
        let mut event = Self::default();
        if let Some(line) = event.consume(row) {
            if self.latest.is_none() {
                self.latest = event.latest;
            }
            for physical in settings.rows(&line).into_iter().rev() {
                self.tail.push_front(physical);
                if self.tail.len() == settings.height {
                    return true;
                }
            }
        }
        false
    }

    async fn resume(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: u64,
        settings: &Settings,
    ) -> Result<(), String> {
        if self.cursor == 0 && after >= u64::from(MAX_PAGE_SIZE) {
            if let Some(state) = client.follow_checkpoint(run, after, settings).await? {
                *self = state;
            }
        }
        Ok(())
    }

    pub async fn read(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
    ) -> Result<Update, String> {
        self.read_page(client, run, after, MAX_PAGE_SIZE).await
    }

    pub async fn read_page(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Update, String> {
        crate::validate_page_size(limit).map_err(|error| error.json())?;
        let settings = Settings::from_env()?;
        self.resume(client, run, after.unwrap_or(u64::MAX), &settings)
            .await?;
        let attached = self.cursor != 0;
        loop {
            let history = after.unwrap_or(0).saturating_sub(self.cursor);
            let limit = if history == 0 {
                limit
            } else {
                history.min(u64::from(MAX_PAGE_SIZE)) as u32
            };
            let page = client
                .status(StatusRequest {
                    run_id: run.into(),
                    after_sequence: self.cursor,
                    limit,
                })
                .await?;
            let details = self.project(&page, after, &settings);
            if (after.is_none() && attached)
                || !page.has_more
                || after.is_some_and(|cursor| self.cursor > cursor)
            {
                if after.is_some_and(|cursor| cursor > self.cursor) {
                    return Err("follow cursor is beyond the recorded run".into());
                }
                return Ok(self.render(&page, after, details, &settings));
            }
        }
    }
}

pub async fn snapshot(
    client: &impl RunClient,
    mut request: StatusRequest,
) -> Result<Value, String> {
    let settings = Settings::from_env()?;
    let mut follow = Follow::default();
    follow
        .resume(client, &request.run_id, u64::MAX, &settings)
        .await?;
    request.after_sequence = follow.cursor;
    let attached = follow.cursor != 0;
    loop {
        let page = client.status(request.clone()).await?;
        follow.project(&page, None, &settings);
        if attached || !page.has_more {
            let update = follow.render(&page, None, Vec::new(), &settings);
            let mut value = serde_json::to_value(&page).map_err(|e| e.to_string())?;
            value["display"] = update
                .finished
                .map_or(update.frame.clone(), |end| {
                    format!("{}\n{end}", update.frame)
                })
                .into();
            return Ok(value);
        }
        request.after_sequence = page.next_sequence;
    }
}

pub async fn status(client: &impl RunClient, request: StatusRequest) -> Result<Value, String> {
    let after = request.after_sequence;
    let page = client.status(request.clone()).await?;
    let mut follow = Follow::default();
    let settings = Settings::from_env()?;
    follow
        .resume(client, &request.run_id, after, &settings)
        .await?;
    while follow.cursor < after {
        let limit = (after - follow.cursor).min(u64::from(MAX_PAGE_SIZE)) as u32;
        let history = client
            .status(StatusRequest {
                run_id: request.run_id.clone(),
                after_sequence: follow.cursor,
                limit,
            })
            .await?;
        follow.project(&history, None, &settings);
        if !history.has_more || history.events.is_empty() {
            break;
        }
    }
    let details = follow.project(&page, Some(after), &settings);
    let update = follow.render(&page, Some(after), details, &settings);
    let mut value = serde_json::to_value(&page).map_err(|e| e.to_string())?;
    let text = if update.text.is_empty() {
        &update.state
    } else {
        &update.text
    };
    value["display"] = format!(
        "next_sequence={} has_more={}\n{text}",
        page.next_sequence, page.has_more
    )
    .into();
    Ok(value)
}

fn printable(text: &str) -> String {
    text.chars()
        .filter(|c| *c == '\n' || !c.is_control())
        .collect()
}

fn finish(page: &StatusResponse, selected: &[String]) -> String {
    let patch = match page.patch_view {
        PatchView::Delivered { bytes: 0 } => "无可应用改动。".into(),
        PatchView::Delivered { bytes } => format!("补丁 {bytes} 字节。查看后是否应用？"),
        PatchView::Omitted { .. } => "补丁超出展示范围，请查看运行制品。".into(),
        PatchView::Unregistered => "无已交付补丁。".into(),
        PatchView::Damaged => "补丁损坏。".into(),
    };
    format!(
        "结束 · {:?} · {} · 选中 {} · 清理 {:?} · {patch}",
        page.run.status,
        page.run.summary,
        if selected.is_empty() {
            "—".into()
        } else {
            selected.join(", ")
        },
        page.run.cleanup
    )
}
