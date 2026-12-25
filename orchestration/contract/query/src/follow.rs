//! Read-only projection of durable run events for terminal and MCP observers.
use crate::display::Settings;
pub use crate::display::REFRESH;
use crate::{RunClient, MAX_PAGE_SIZE};
use chrono::{DateTime, Utc};
use orchestration_contract::run::PatchApplication::{self, Applied, Failed, NotAttempted};
use orchestration_contract::{
    event::{EventPayload, RunEvent},
    run::{PatchView, ResultRequest, RunStatus, RunSummary, StatusRequest, StatusResponse},
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Default, serde::Deserialize, Serialize)]
pub struct Follow {
    cursor: u64,
    phase: Option<RunStatus>,
    round: Option<i64>,
    tokens: Option<(u64, bool)>,
    first: Option<i64>,
    last: Option<i64>,
    #[serde(skip)]
    tail: VecDeque<EventLine>,
    #[serde(skip)]
    compact: bool,
    active: BTreeMap<String, String>,
    scores: BTreeMap<String, (String, f64)>,
    revision: Option<i64>,
    selected: Vec<String>,
    nodes: BTreeMap<String, TreeNode>,
    author_round: Option<(u64, String)>,
}

#[derive(Default, serde::Deserialize, Serialize)]
struct TreeNode {
    first: u64,
    role: String,
    status: String,
    parents: Vec<String>,
}

impl TreeNode {
    fn add_parent(&mut self, id: String) {
        if !self.parents.contains(&id) {
            self.parents.push(id);
        }
    }
}

#[derive(Clone)]
struct EventLine {
    sequence: u64,
    timestamp_ms: Option<i64>,
    text: String,
    failed: bool,
    terminal_text: TerminalText,
}

#[derive(Clone)]
enum TerminalText {
    Same,
    Short(String),
    InResult,
}

#[derive(Clone, Copy)]
enum EventPrefix {
    Sequence,
    ElapsedSince(Option<i64>),
}

impl EventLine {
    fn render(&self, compact: bool, prefix: EventPrefix) -> Option<String> {
        let text: &str = match (&self.terminal_text, compact) {
            _ if self.failed => "Failed",
            (TerminalText::Short(text), true) => text,
            (TerminalText::InResult, true) => return None,
            _ => &self.text,
        };
        let prefix = match prefix {
            EventPrefix::Sequence => format!("#{}", self.sequence),
            EventPrefix::ElapsedSince(start) => self
                .timestamp_ms
                .zip(start)
                .map(|(event, start)| elapsed_clock(event.saturating_sub(start).max(0) / 1000))
                .unwrap_or_else(|| "—".into()),
        };
        Some(format!("{prefix} {text}"))
    }
}

fn elapsed_clock(seconds: i64) -> String {
    let minutes = seconds / 60;
    let seconds = seconds % 60;
    if minutes < 60 {
        format!("{minutes}:{seconds:02}")
    } else {
        format!("{}:{:02}:{seconds:02}", minutes / 60, minutes % 60)
    }
}

#[derive(Serialize)]
pub struct Update {
    #[serde(skip)]
    pub status: RunStatus,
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

pub fn solution(text: &str) -> &str {
    text.split_once("<solution>")
        .and_then(|(_, body)| body.split_once("</solution>"))
        .map_or(text, |(body, _)| body)
        .trim()
}

pub fn first_line(text: &str) -> String {
    let mut chars = text
        .trim()
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .chars()
        .filter(|c| !c.is_control());
    let mut line: String = chars.by_ref().take(160).collect();
    if chars.next().is_some() {
        line.push('…');
    }
    line
}

fn extension(name: &str, data: &Value) -> Option<String> {
    let node = data["node_id"].as_str().unwrap_or("—");
    let parent = data["parent_id"].as_str().unwrap_or("—");
    Some(match name {
        "plugin.progress"
            if data["summary"]
                .as_str()
                .is_some_and(|summary| summary.contains("[REDACTED]")) =>
        {
            "Progress [REDACTED]".into()
        }
        name if name.starts_with("plugin.") => return None,
        "selection_review" => format!(
            "{} shortlisted · {}",
            data["shortlisted"],
            data["method"].as_str().unwrap_or("—")
        ),
        "selection_decision" => format!(
            "{node} · {}",
            data["reason"]
                .as_str()
                .or_else(|| data["label"].as_str())
                .unwrap_or("—")
        ),
        "expansion" => format!("{node} forked from {parent}"),
        "parent_choice" => format!("Round {}: expanding {node}", data["round"]),
        "author_round" => {
            let phase = data["phase"].as_str().unwrap_or("—");
            let round = data["round"]
                .as_u64()
                .map_or_else(String::new, |round| format!(" {}", round.saturating_add(1)));
            let revision = data["revision"]
                .as_i64()
                .or_else(|| data["base_revision"].as_i64());
            let mut text = format!("Author round{round} {phase}");
            if phase == "failed" {
                if let Some(revision) = revision {
                    text.push_str(&format!(", keeping v{revision}"));
                }
                if let Some(reason) = data["reason"].as_str() {
                    text.push_str(&format!(": {}", first_line(reason)));
                }
            }
            text
        }
        "node_stage" => match data["stage"].as_str()? {
            "forking" => format!("{node} forking from {parent}"),
            stage @ ("fork_failed" | "failed" | "stopped") => {
                let mut text = if stage == "fork_failed" {
                    format!("{node} could not fork from {parent}")
                } else if let Some(phase) = data["failed_stage"].as_str() {
                    format!("{node} {stage} during {}", phase.replace('_', " "))
                } else {
                    format!("{node} {stage}")
                };
                if let Some(reason) = data["reason"].as_str() {
                    text.push_str(&format!(": {}", first_line(reason)));
                }
                text
            }
            stage => format!("{node} {stage}"),
        },
        "oracle" if node == "author" => format!("author published oracle v{}", data["revision"]),
        "oracle" => format!("{node} used oracle v{}", data["revision"]),
        "branch_message" => {
            let reply = first_line(solution(data["summary"].as_str().unwrap_or("")));
            if reply.is_empty() {
                format!("{node} replied")
            } else {
                format!("{node} replied: {reply}")
            }
        }
        "evaluation" => {
            let score = data["score"]
                .as_f64()
                .map_or_else(|| "—".into(), |score| format!("{score:?}"));
            let version = data["revision"]
                .as_i64()
                .map_or_else(String::new, |rev| format!(" (v{rev})"));
            let purpose = match data["purpose"].as_str() {
                None | Some("solver") => String::new(),
                Some(purpose) => format!(" · {}", purpose.replace('_', " ")),
            };
            format!("{node} evaluated {score}{version}{purpose}")
        }
        "evaluation_failed" => format!(
            "{node} reevaluation failed (v{}): {}",
            data["revision"],
            first_line(data["reason"].as_str().unwrap_or(""))
        ),
        "search_stopped" => {
            let reason = match data["reason"].as_str().unwrap_or("unknown reason") {
                "node_budget" => "node limit".into(),
                "early_stop_satisfied" => "full-score threshold met and author idle".into(),
                "challenge_satisfied" => "challenge passed".into(),
                "no_candidates" => "no candidates".into(),
                reason => reason.replace('_', " "),
            };
            format!("Search stopped: {reason}")
        }
        "epoch" => format!(
            "Oracle v{}: rescored {} nodes",
            data["revision"], data["node_count"]
        ),
        "challenge_started" => format!("Challenge started for {parent} (v{})", data["revision"]),
        "retry" => format!("{node} retrying (attempt {})", data["attempt"]),
        "turn_failed" => format!("{node} turn failed"),
        "official_evaluation" => format!(
            "Official evaluation for {node}: {}",
            data["status"].as_str().unwrap_or("—")
        ),
        "challenge_result" => {
            let passed = data["passed_nodes"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            if data["success"] == true {
                format!("challenge passed: {passed}")
            } else if data["reason"] == "author_revision_failed" {
                "challenge incomplete: oracle revision failed".into()
            } else {
                "challenge failed".into()
            }
        }
        _ => name.into(),
    })
}

impl Follow {
    pub fn terminal() -> Self {
        Self {
            compact: true,
            ..Self::default()
        }
    }

    pub fn consume(&mut self, row: RunEvent) -> Option<String> {
        let line = self.event_line(row)?;
        line.render(false, EventPrefix::ElapsedSince(self.first))
    }

    fn node(&mut self, id: &str) -> &mut TreeNode {
        let first = self.cursor;
        self.nodes.entry(id.into()).or_insert_with(|| TreeNode {
            first,
            ..Default::default()
        })
    }

    fn tree_event(&mut self, name: &str, id: &str, data: &Value) {
        match name {
            "challenge_started" | "challenge_result" => {
                if let Some(parent) = data["parent_id"].as_str().filter(|id| !id.is_empty()) {
                    self.node(parent);
                }
            }
            _ if id.is_empty() => {}
            "expansion" | "node_stage" => {
                let node = self.node(id);
                if let Some(parent) = data["parent_id"].as_str() {
                    node.add_parent(parent.into());
                }
                if name == "node_stage" {
                    if let Some(stage) = data["stage"].as_str() {
                        node.status = stage.into();
                    }
                    if node.role.is_empty() {
                        node.role = "solver".into();
                    }
                }
            }
            "author_round" => {
                self.node(id).role = "author".into();
                if let (Some(round), Some(phase)) = (data["round"].as_u64(), data["phase"].as_str())
                {
                    self.author_round = Some((round.saturating_add(1), phase.into()));
                }
            }
            "evaluation"
            | "oracle"
            | "parent_choice"
            | "branch_message"
            | "retry"
            | "turn_failed"
            | "evaluation_failed"
            | "official_evaluation" => {
                self.node(id);
            }
            _ => {}
        }
    }

    fn event_line(&mut self, row: RunEvent) -> Option<EventLine> {
        self.cursor = row.sequence;
        let timestamp_ms = row
            .timestamp
            .parse::<DateTime<Utc>>()
            .ok()
            .map(|time| time.timestamp_millis());
        if let Some(timestamp) = timestamp_ms {
            self.first.get_or_insert(timestamp);
            if !matches!(
                self.phase,
                Some(
                    RunStatus::Completed
                        | RunStatus::Cancelled
                        | RunStatus::Failed
                        | RunStatus::Interrupted
                )
            ) {
                self.last = Some(timestamp);
            }
        }
        let failed = matches!(
            &row.event,
            EventPayload::Lifecycle {
                status: RunStatus::Failed,
                ..
            }
        );
        let mut terminal_text = TerminalText::Same;
        let text = match row.event {
            EventPayload::Lifecycle {
                status, summary, ..
            } => {
                self.phase = Some(status);
                if matches!(
                    status,
                    RunStatus::Completed
                        | RunStatus::Failed
                        | RunStatus::Cancelled
                        | RunStatus::Interrupted
                ) {
                    self.active.clear();
                }
                let summary = first_line(&summary);
                let label = format!("{status:?}");
                terminal_text = match (status, summary.as_str()) {
                    (RunStatus::Completed, _) => TerminalText::InResult,
                    (RunStatus::Accepted, "accepted; awaiting worker") => {
                        TerminalText::Short("Accepted, waiting for worker".into())
                    }
                    (RunStatus::Running, "worker running") => TerminalText::Short(label.clone()),
                    (_, summary) if summary.is_empty() || summary.eq_ignore_ascii_case(&label) => {
                        TerminalText::Short(label.clone())
                    }
                    _ => TerminalText::Same,
                };
                format!("{label}: {summary}")
            }
            EventPayload::Node {
                node_id,
                status,
                role,
                parents,
            } => {
                let node = self.node(&node_id);
                node.role = role;
                node.status.clone_from(&status);
                for parent in parents {
                    node.add_parent(parent);
                }
                if matches!(status.as_str(), "running" | "pending" | "retrying") {
                    self.active.insert(node_id.clone(), status.clone());
                } else {
                    self.active.remove(&node_id);
                }
                format!("{node_id} {status}")
            }
            EventPayload::Score {
                node_id,
                metrics,
                evaluation_version,
            } => {
                self.node(&node_id);
                let display =
                    if let Some(score) = metrics.get("score").or_else(|| metrics.values().next()) {
                        self.scores
                            .insert(node_id.clone(), (evaluation_version.clone(), *score));
                        format!("{score:?}")
                    } else {
                        self.scores.remove(&node_id);
                        "—".into()
                    };
                let version = score_version(&evaluation_version);
                format!("{node_id} scored {display} ({version})")
            }
            EventPayload::Extension {
                namespace,
                name,
                data,
                ..
            } if namespace == "agent" && name == "job_usage" => {
                let usage = &data["run_usage"];
                self.tokens = usage["tokens"]
                    .as_u64()
                    .map(|n| (n, usage["token_usage_incomplete"] == true));
                return None;
            }
            EventPayload::Selection { candidate_ids, .. } => {
                self.selected = candidate_ids;
                terminal_text = TerminalText::InResult;
                format!("Selected {}", self.selected.join(", "))
            }
            EventPayload::Extension {
                namespace,
                name,
                data,
                ..
            } if orchestration_contract::algorithm(&namespace).is_some() => {
                if name == "parent_choice" {
                    self.round = data["round"].as_i64();
                }
                let node = data["node_id"].as_str().unwrap_or("");
                self.tree_event(&name, node, &data);
                if name == "oracle" && node == "author" {
                    self.revision = data["revision"].as_i64();
                } else if name == "author_round" {
                    if data["phase"] == "started" {
                        self.active.insert(node.into(), "writing oracle".into());
                    } else {
                        self.active.remove(node);
                        if let Some(revision) = data["revision"].as_i64() {
                            self.revision = Some(revision);
                        }
                    }
                } else if name == "node_stage" {
                    if let Some(stage) = data["stage"].as_str() {
                        if matches!(
                            stage,
                            "fork_failed"
                                | "failed"
                                | "stopped"
                                | "completed"
                                | "cancelled"
                                | "interrupted"
                                | "skipped"
                        ) {
                            self.active.remove(node);
                        } else {
                            self.active.insert(node.into(), stage.into());
                        }
                    }
                } else if name == "evaluation"
                    && matches!(
                        data["purpose"].as_str(),
                        Some("parent_retest" | "epoch_retest" | "challenge_retest")
                    )
                    && !node.is_empty()
                {
                    if let (Some(score), Some(version)) =
                        (data["score"].as_f64(), data["revision"].as_i64())
                    {
                        self.scores
                            .insert(node.into(), (format!("oracle-v{version}"), score));
                    }
                }
                extension(&name, &data)?
            }
            EventPayload::Extension {
                namespace,
                name,
                data,
                ..
            } if namespace == "run-manager" && name == "execution_recording" => {
                terminal_text = TerminalText::InResult;
                crate::recording_line(
                    data["complete"].as_bool()?,
                    data["last_sequence"].as_u64()?,
                    data["reason"].as_str(),
                )
            }
            EventPayload::Extension {
                namespace,
                name,
                data,
                ..
            } if namespace == "run-manager" && name.starts_with("candidate_") => format!(
                "{} · {name} · {}",
                data["node_id"].as_str().unwrap_or("—"),
                data["status"]
                    .as_str()
                    .or_else(|| data["reason"].as_str())
                    .unwrap_or("captured")
            ),
            EventPayload::Artifact { .. } | EventPayload::Execution { .. } => return None,
            EventPayload::Extension { name, .. } if !name.starts_with("plugin.") => name,
            _ => return None,
        };
        Some(EventLine {
            sequence: row.sequence,
            timestamp_ms,
            text: first_line(&text),
            failed,
            terminal_text,
        })
    }

    fn tree(&self, run: &str, page: &Update) -> String {
        let phase = match self.phase.unwrap_or(page.status) {
            RunStatus::Accepted => "已接受",
            RunStatus::Running => "运行中",
            RunStatus::Cancelling => "取消中",
            RunStatus::Completed => "已完成",
            RunStatus::Cancelled => "已取消",
            RunStatus::Failed => "失败",
            RunStatus::Interrupted => "中断",
        };
        let mut header = format!("{run} · {phase}");
        if let Some((round, state)) = &self.author_round {
            header.push_str(&format!(" · 出题第 {round} 轮 {}", label(state)));
        }
        header.push_str(&format!(
            " · {}",
            self.elapsed(page.has_more || page.terminal)
        ));
        let mut lines = vec![header];

        let mut path = BTreeSet::new();
        let mut pending: Vec<_> = self.selected.iter().collect();
        while let Some(id) = pending.pop() {
            if let Some(node) = self.nodes.get(id) {
                if path.insert(id) {
                    pending.extend(&node.parents);
                }
            }
        }

        let visible = |id: &String| self.nodes.get(id).is_some_and(|n| n.role != "author");
        let mut order: Vec<_> = self.nodes.keys().filter(|id| visible(id)).collect();
        order.sort_by_key(|id| self.nodes[*id].first);
        let mut children = BTreeMap::<_, Vec<_>>::new();
        for &id in &order {
            let parent = self.nodes[id]
                .parents
                .iter()
                .find(|&p| p != id && visible(p));
            children.entry(parent).or_default().push(id);
        }
        // Walk roots first. If a parent cycle has no root, show its back edge as a reference.
        let mut seen = BTreeSet::new();
        for &root in children.get(&None).into_iter().flatten().chain(&order) {
            let mut stack = vec![(root, None, String::new(), "")];
            while let Some((id, parent, prefix, branch)) = stack.pop() {
                if !seen.insert(id) {
                    continue;
                }
                let node = &self.nodes[id];
                let mut line = format!("{prefix}{branch}{id}  {}", label(&node.status));
                if let Some((version, score)) = self.scores.get(id) {
                    line.push_str(&format!("  {score} {}", score_version(version)));
                }
                for other in &node.parents {
                    if other != id && Some(other) != parent && visible(other) {
                        line.push_str(&format!("  ↖ {other}"));
                    }
                }
                if self.selected.contains(id) {
                    line.push_str("  ◆ 选中");
                } else if path.contains(id) {
                    line.push_str("  ◇");
                }
                lines.push(line);
                if let Some(kids) = children.get(&Some(id)) {
                    let indent = match branch {
                        "├─ " => "│  ",
                        "└─ " => "   ",
                        _ => "",
                    };
                    for (i, &kid) in kids.iter().rev().enumerate() {
                        let edge = if i == 0 { "└─ " } else { "├─ " };
                        stack.push((kid, Some(id), format!("{prefix}{indent}"), edge));
                    }
                }
            }
        }
        lines
            .iter_mut()
            .for_each(|line| line.retain(|c| !c.is_control()));
        lines.join("\n")
    }

    fn best_score(&self) -> Option<(&str, f64)> {
        let suffix = self.revision.map(|v| format!("oracle-v{v}"));
        self.scores
            .iter()
            .filter(|(_, (version, _))| {
                suffix
                    .as_deref()
                    .is_none_or(|s| version.rsplit(':').next() == Some(s))
            })
            .max_by(|(left_id, (_, left)), (right_id, (_, right))| {
                left.total_cmp(right).then_with(|| right_id.cmp(left_id))
            })
            .map(|(id, (_, score))| (id.as_str(), *score))
    }

    fn current(&self, page: &StatusResponse, terminal: bool) -> String {
        let active = self.active.keys().map(String::as_str).collect::<Vec<_>>();
        let best = self
            .best_score()
            .map(|(id, score)| format!("{score} {id}"))
            .unwrap_or_else(|| "—".into());
        let phase = self
            .phase
            .or_else(|| (!page.has_more).then_some(page.run.status))
            .map(|phase| format!("{phase:?}"))
            .unwrap_or_else(|| "—".into());
        let elapsed = self.elapsed(page.has_more || terminal);
        let active = if terminal || active.is_empty() {
            if self.compact {
                String::new()
            } else {
                " · Active none".into()
            }
        } else {
            format!(" · Active {}", active.join(", "))
        };
        let oracle = match self.revision {
            Some(revision) => format!(" · Oracle v{revision}"),
            None if self.compact => String::new(),
            None => " · Oracle —".into(),
        };
        let usage = if page.has_more {
            self.tokens
        } else {
            Some((page.usage.tokens, page.usage.token_usage_incomplete))
        };
        let tokens = match usage {
            Some((n, true)) => format!("{n} (partial)"),
            Some((n, false)) => n.to_string(),
            None => "—".into(),
        };
        format!(
            "Phase {phase} · Round {}{active}{oracle} · Best {best} · Elapsed {elapsed} · Tokens {tokens}",
            self.round
                .map(|r| r.to_string())
                .unwrap_or_else(|| "—".into())
        )
    }

    pub fn elapsed(&self, settled: bool) -> String {
        self.first
            .zip(if settled {
                self.last
            } else {
                Some(Utc::now().timestamp_millis())
            })
            .map(|(start, end)| format!("{}s", end.saturating_sub(start).max(0) / 1000))
            .unwrap_or_else(|| "—".into())
    }

    fn project(
        &mut self,
        page: &StatusResponse,
        after: Option<u64>,
        settings: &Settings,
    ) -> Vec<EventLine> {
        let mut lines = Vec::new();
        for row in &page.events {
            let fresh = after.is_some_and(|cursor| row.sequence > cursor);
            if let Some(line) = self.event_line(row.clone()) {
                if fresh {
                    lines.push(line.clone());
                }
                self.tail.push_back(line);
                if self.tail.len() > settings.height {
                    self.tail.pop_front();
                }
            }
        }
        lines
    }

    fn render(
        &self,
        page: &StatusResponse,
        after: Option<u64>,
        details: Vec<EventLine>,
        settings: &Settings,
        prefix: EventPrefix,
    ) -> Update {
        let terminal = !page.has_more
            && matches!(
                page.run.status,
                RunStatus::Completed
                    | RunStatus::Cancelled
                    | RunStatus::Interrupted
                    | RunStatus::Failed
            );
        let details: Vec<_> = details
            .iter()
            .filter_map(|line| line.render(self.compact, prefix))
            .collect();
        let mut tail: VecDeque<_> = self
            .tail
            .iter()
            .filter_map(|line| line.render(self.compact, prefix))
            .flat_map(|line| settings.rows(&line))
            .collect();
        tail.drain(..tail.len().saturating_sub(settings.height));
        let state = printable(&self.current(page, terminal)).replace('\n', " ");
        let finished = (terminal && matches!(prefix, EventPrefix::Sequence))
            .then(|| printable(&finish(page, &self.selected)));
        let frame = settings.frame(&state, &tail);
        let mut lines = Vec::new();
        if after.is_none() || !details.is_empty() || terminal {
            lines.push(state.clone());
        }
        if after.is_none() {
            lines.extend(tail.iter().cloned());
        } else {
            lines.extend(details.iter().cloned());
        }
        lines.extend(finished.iter().cloned());
        Update {
            status: page.run.status,
            text: lines.join("\n"),
            frame,
            state,
            rows: if after.is_none() {
                tail.into_iter().collect()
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
        if let Some(line) = event.event_line(row) {
            self.tail.push_front(line);
        }
        self.tail.len() >= settings.height
    }

    async fn resume(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: u64,
        settings: &Settings,
    ) -> Result<(), String> {
        if self.cursor == 0 && after >= u64::from(MAX_PAGE_SIZE) {
            if let Some(mut state) = client.follow_checkpoint(run, after, settings).await? {
                state.compact = self.compact;
                *self = state;
            }
        }
        Ok(())
    }

    pub async fn next_page(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Update, String> {
        let page = self.next_update(client, run, after, limit, None).await?;
        Ok(self.with_report(page))
    }

    pub(crate) async fn next_update(
        &mut self,
        client: &impl RunClient,
        run: &str,
        mut after: Option<u64>,
        limit: u32,
        mut progress: Option<&mut dyn crate::Progress>,
    ) -> Result<Update, String> {
        loop {
            let page = self.read_update(client, run, after, limit, None).await?;
            if let Some(progress) = &mut progress {
                progress.send(self.tree(run, &page)).await?;
            }
            if page.terminal || page.has_more || !page.text.is_empty() {
                return Ok(page);
            }
            after = Some(page.next_sequence);
            tokio::time::sleep(REFRESH).await;
        }
    }

    pub async fn read_page(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Update, String> {
        self.read_page_with_settings(client, run, after, limit, None)
            .await
    }

    pub async fn read_page_with_settings(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
        settings: Option<Settings>,
    ) -> Result<Update, String> {
        let page = self
            .read_update(client, run, after, limit, settings)
            .await?;
        Ok(self.with_report(page))
    }

    fn with_report(&self, mut page: Update) -> Update {
        if let (false, Some(body)) = (self.compact, &page.finished) {
            page.text.push('\n');
            page.text.push_str(body);
        }
        page
    }

    async fn read_update(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
        settings: Option<Settings>,
    ) -> Result<Update, String> {
        let mut page = self.progress(client, run, after, limit, settings).await?;
        if page.terminal {
            let request = ResultRequest { run_id: run.into() };
            let body = match crate::result::query(client, request).await {
                Ok(entry) => entry["display"].as_str().unwrap().to_owned(),
                Err(error) => crate::result::unavailable(client, run, page.status, &error),
            };
            page.finished = Some(body);
        }
        Ok(page)
    }

    pub async fn progress(
        &mut self,
        client: &impl RunClient,
        run: &str,
        after: Option<u64>,
        limit: u32,
        settings: Option<Settings>,
    ) -> Result<Update, String> {
        crate::validate_page_size(limit).map_err(|error| error.json())?;
        let settings = match settings {
            Some(settings) => settings,
            None => Settings::from_env()?,
        };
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
                .await?
                .page;
            let details = self.project(&page, after, &settings);
            if (after.is_none() && attached)
                || !page.has_more
                || after.is_some_and(|cursor| self.cursor > cursor)
            {
                if after.is_some_and(|cursor| cursor > self.cursor) {
                    return Err(crate::invalid("follow cursor is beyond the recorded run").json());
                }
                let prefix = EventPrefix::ElapsedSince(self.first);
                return Ok(self.render(&page, after, details, &settings, prefix));
            }
        }
    }
}

pub async fn snapshot(
    client: &impl RunClient,
    mut request: StatusRequest,
) -> Result<Value, String> {
    let mut settings = Settings::from_env()?;
    settings.width = usize::MAX;
    let mut follow = Follow::default();
    follow
        .resume(client, &request.run_id, u64::MAX, &settings)
        .await?;
    request.after_sequence = follow.cursor;
    let attached = follow.cursor != 0;
    loop {
        let entry = client.status(request.clone()).await?;
        let page = &entry.page;
        follow.project(page, None, &settings);
        if attached || !page.has_more {
            let update = follow.render(page, None, Vec::new(), &settings, EventPrefix::Sequence);
            let mut value = serde_json::to_value(&entry).map_err(|e| e.to_string())?;
            value["display"] = format!("run_id={}\n{}", page.run.run_id, update.text).into();
            return Ok(value);
        }
        request.after_sequence = page.next_sequence;
    }
}

pub async fn status(client: &impl RunClient, request: StatusRequest) -> Result<Value, String> {
    let after = request.after_sequence;
    let entry = client.status(request.clone()).await?;
    let page = &entry.page;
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
            .await?
            .page;
        follow.project(&history, None, &settings);
        if !history.has_more || history.events.is_empty() {
            break;
        }
    }
    let details = follow.project(page, Some(after), &settings);
    let update = follow.render(page, Some(after), details, &settings, EventPrefix::Sequence);
    let mut value = serde_json::to_value(&entry).map_err(|e| e.to_string())?;
    let text = if update.text.is_empty() {
        &update.state
    } else {
        &update.text
    };
    value["display"] = format!(
        "run_id={}\n{text}\nnext_sequence={} has_more={}",
        page.run.run_id, page.next_sequence, page.has_more
    )
    .into();
    Ok(value)
}

fn score_version(version: &str) -> &str {
    let tail = version.rsplit(':').next().unwrap_or(version);
    tail.strip_prefix("oracle-").unwrap_or(tail)
}

fn label(status: &str) -> &str {
    match status {
        "prepared" => "就绪",
        "started" | "running" => "进行中",
        "forking" => "分叉中",
        "solving" => "解题中",
        "pending_score" => "待评分",
        "scoring" => "评分中",
        "completed" => "完成",
        "cancelled" => "已取消",
        "failed" => "失败",
        "unchanged" => "未改动",
        "" => "—",
        other => other,
    }
}

fn printable(text: &str) -> String {
    text.chars()
        .filter(|c| *c == '\n' || !c.is_control())
        .collect()
}

pub fn patch_message(outcome: &PatchApplication, path: Option<&std::path::Path>) -> String {
    let line = match (outcome, path) {
        (Applied { repository }, _) => format!("Patch: applied to {repository} (uncommitted)"),
        (Failed { reason, patch }, _) => {
            let reason = first_line(reason);
            format!("Patch not applied: {reason}. Apply {patch} manually.")
        }
        (NotAttempted, Some(p)) => format!("Patch: {} (saved for manual application)", p.display()),
        (NotAttempted, None) => "Patch saved for manual application".into(),
    };
    printable(&line).replace('\n', " ")
}

pub fn patch_line(run: &RunSummary, view: &PatchView, dir: Option<&std::path::Path>) -> String {
    match view {
        PatchView::Delivered { bytes: 0 } => "Patch: no changes".into(),
        PatchView::Delivered { .. } | PatchView::Omitted { .. } => {
            let path = dir.map(|dir| dir.join("selected.patch"));
            match (&run.patch_application, path.as_deref()) {
                (Some(outcome), path) => patch_message(outcome, path),
                (None, Some(p)) => format!("Patch: {} (application unknown)", p.display()),
                (None, None) => "Patch saved (application unknown)".into(),
            }
        }
        PatchView::Unregistered => "Patch: none".into(),
        PatchView::Damaged => "Patch: damaged".into(),
    }
}

fn finish(page: &StatusResponse, selected: &[String]) -> String {
    if page.run.status == RunStatus::Failed {
        return format!(
            "Finished · Failed · {} · Cleanup {:?}",
            first_line(&page.run.summary),
            page.run.cleanup
        );
    }
    let patch = patch_line(&page.run, &page.patch_view, None);
    format!(
        "Finished · {:?} · Selected {} · Cleanup {:?} · {patch}",
        page.run.status,
        if selected.is_empty() {
            "—".into()
        } else {
            selected.join(", ")
        },
        page.run.cleanup
    )
}

#[test]
fn partial_usage_follows_the_visible_cursor() {
    let mut page: StatusResponse = serde_json::from_value(serde_json::json!({
        "run":{"run_id":"r","status":"running","summary":"","cleanup":"pending"},
        "events":[],"next_sequence":1,"has_more":true,"patch_view":{"status":"unregistered"},
        "usage":{"tokens":42,"cost_microunits":0,"token_usage_incomplete":true}
    }))
    .unwrap();
    let mut follow = Follow::default();
    follow.consume(serde_json::from_value(serde_json::json!({
        "run_id":"r","sequence":1,"source":{"source":"agent.job_usage","source_sequence":1},
        "timestamp":"2026-01-01T00:00:00Z",
        "type":"extension","payload":{"namespace":"agent","name":"job_usage","version":"1",
            "schema":"urn:test","data":{"run_usage":{"tokens":17,"token_usage_incomplete":true}}}
    })).unwrap());
    for (has_more, count) in [(true, "17"), (false, "42")] {
        page.has_more = has_more;
        let state = follow.current(&page, false);
        assert!(state.contains(count) && state.contains("partial"));
    }
}

#[test]
fn retest_without_a_separate_score_supplies_the_current_best() {
    let events: Vec<RunEvent> =
        serde_json::from_str(include_str!("../../../viewer/tests/retest-events.json")).unwrap();
    let mut follow = Follow::default();
    for event in events {
        follow.consume(event);
    }
    assert_eq!(follow.best_score(), Some(("n", 0.9)));
}
