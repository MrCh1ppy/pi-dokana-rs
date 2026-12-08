//! Read-only terminal viewer for the engine's snapshot and notification RPCs.
//!
//! The caller owns discovery and the initial `hello` request. This module only
//! reads snapshots and waits for engine notifications; closing never affects tasks.

use std::{
    collections::{HashMap, HashSet},
    io::{self, IsTerminal, Write},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Context, Result};
use crossterm::{
    cursor::{Hide, Show},
    event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind},
    execute,
    style::ResetColor,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use futures_util::StreamExt;
use ratatui::{
    backend::CrosstermBackend,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph, Wrap},
    Terminal,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::mpsc,
};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(35);
const MAX_EVENTS_PER_TASK: usize = 512;
const UNASSIGNED: &str = "";

/// Run the viewer on an already discovered and authenticated observation stream.
/// `hello` must have completed successfully before this function is called.
pub async fn run(stream: UnixStream, viewer_token: String) -> Result<()> {
    let tty = io::stdin().is_terminal() && io::stdout().is_terminal();
    let (tx, rx) = mpsc::channel(4);
    let worker = tokio::spawn(observe_and_wait(stream, viewer_token, tx));
    let result = if tty {
        interactive(rx).await
    } else {
        plain(rx).await
    };
    worker.abort();
    result
}

async fn observe_and_wait(stream: UnixStream, viewer_token: String, tx: mpsc::Sender<Update>) {
    let result = observe_wait_loop(stream, &viewer_token, &tx).await;
    let _ = tx
        .send(Update::Disconnected(
            result.as_ref().err().map(|_| "观察连接断开".to_owned()),
        ))
        .await;
}

async fn observe_wait_loop(
    stream: UnixStream,
    viewer_token: &str,
    tx: &mpsc::Sender<Update>,
) -> Result<()> {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    let mut cursor = 0_i64;
    let mut request_id = 2_u64;
    loop {
        let request = json!({
            "jsonrpc": "2.0", "id": request_id, "method": "observe",
            "params": {"cursor": cursor}
        });
        write
            .write_all(serde_json::to_string(&request)?.as_bytes())
            .await?;
        write.write_all(b"\n").await?;
        let line = tokio::time::timeout(REQUEST_TIMEOUT, lines.next_line())
            .await
            .context("viewer snapshot timed out")??
            .ok_or_else(|| anyhow!("observation stream closed"))?;
        let response: Value = serde_json::from_str(&line)?;
        if let Some(error) = response.get("error") {
            return Err(anyhow!(
                "viewer snapshot failed: {}",
                error["message"].as_str().unwrap_or("unknown error")
            ));
        }
        let page: Page = serde_json::from_value(response["result"].clone())?;
        cursor = page.next_cursor.max(cursor);
        tx.send(Update::Page(page)).await?;
        request_id += 1;
        let wait = json!({
            "jsonrpc":"2.0", "id":request_id, "method":"viewer_wait",
            "params":{"token":viewer_token,"cursor":cursor,"timeout_ms":25_000}
        });
        write
            .write_all(serde_json::to_string(&wait)?.as_bytes())
            .await?;
        write.write_all(b"\n").await?;
        let line = tokio::time::timeout(REQUEST_TIMEOUT, lines.next_line())
            .await
            .context("viewer notification wait timed out")??
            .ok_or_else(|| anyhow!("viewer notification stream closed"))?;
        let response: Value = serde_json::from_str(&line)?;
        if let Some(error) = response.get("error") {
            return Err(anyhow!(
                "viewer notification wait failed: {}",
                error["message"].as_str().unwrap_or("unknown error")
            ));
        }
        request_id += 1;
    }
}

#[derive(Debug)]
enum Update {
    Page(Page),
    Disconnected(Option<String>),
}

#[derive(Debug, Default, Deserialize)]
struct Page {
    #[serde(default)]
    events: Vec<Activity>,
    #[serde(default)]
    snapshot: Vec<TaskStatus>,
    #[serde(default)]
    gap: bool,
    #[serde(default)]
    reset: bool,
    #[serde(default)]
    next_cursor: i64,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct Activity {
    #[serde(default)]
    seq: i64,
    #[serde(default)]
    task_id: String,
    #[serde(default, alias = "kind")]
    r#type: String,
    #[serde(default)]
    payload: String,
    #[serde(default)]
    created_at: i64,
    #[serde(default)]
    status: String,
    #[serde(default, alias = "root_task_id", alias = "top_task_id")]
    root_id: Option<String>,
    #[serde(default, alias = "owner_worker_id", alias = "parent_task_id")]
    parent_id: Option<String>,
    #[serde(default)]
    wait_target: Option<String>,
    #[serde(default)]
    active_children: Option<usize>,
    #[serde(default)]
    call_id: Option<String>,
    #[serde(default)]
    duration_ms: Option<u64>,
    #[serde(default)]
    outcome: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct TaskStatus {
    task_id: String,
    status: String,
    #[serde(default)]
    created_at: Option<i64>,
    #[serde(default)]
    active_children: Option<usize>,
    #[serde(default)]
    elapsed_secs: Option<u64>,
    #[serde(default)]
    waiting_on: Option<String>,
    #[serde(default)]
    waiting_on_task_id: Option<String>,
}

#[derive(Default)]
struct View {
    events: Vec<Activity>,
    status: String,
    created_at: Option<i64>,
    active_children: Option<usize>,
    elapsed_secs: Option<u64>,
    waiting_on: Option<String>,
    waiting_on_task_id: Option<String>,
    finished_at: Option<i64>,
    offset: usize,
    following: bool,
    new_events: usize,
    expanded: HashSet<i64>,
    visible_seq: Option<i64>,
}

#[derive(Default)]
struct App {
    tasks: Vec<String>,
    views: HashMap<String, View>,
    selected: usize,
    connected: bool,
    error: Option<String>,
}

impl App {
    fn apply(&mut self, update: Update) -> bool {
        match update {
            Update::Page(page) => {
                self.connected = true;
                self.error = None;
                if page.reset || page.gap {
                    self.views.clear();
                    self.tasks.clear();
                    self.selected = 0;
                }
                let visible: HashSet<String> =
                    page.snapshot.iter().map(|t| t.task_id.clone()).collect();
                self.views
                    .retain(|id, _| visible.contains(id) || id == UNASSIGNED);
                self.tasks.retain(|id| {
                    visible.contains(id) || self.views.get(id).is_some_and(|v| !v.events.is_empty())
                });
                for status in page.snapshot {
                    self.ensure_task(&status.task_id);
                    let view = self.views.get_mut(&status.task_id).expect("task inserted");
                    view.status = clean(&status.status, 40);
                    view.created_at = status.created_at.or(view.created_at);
                    view.active_children = status.active_children;
                    view.elapsed_secs = status.elapsed_secs.or(view.elapsed_secs);
                    view.waiting_on = status.waiting_on;
                    view.waiting_on_task_id = status.waiting_on_task_id;
                    if is_terminal(&view.status) && view.finished_at.is_none() {
                        view.finished_at = Some(now_seconds());
                    }
                }
                for event in page.events {
                    let selected = self.selected_id().map(str::to_owned);
                    let Some(root) = self.route(&event) else {
                        continue;
                    };
                    let seq = event.seq;
                    let view = self.views.get_mut(&root).expect("route inserts task");
                    if view.events.last().is_some_and(|last| seq <= last.seq) {
                        continue;
                    }
                    if view.events.len() == MAX_EVENTS_PER_TASK {
                        let removed = view.events.remove(0);
                        view.expanded.remove(&removed.seq);
                    }
                    view.status = if view.status.is_empty()
                        && (event.task_id == root || root == UNASSIGNED)
                    {
                        clean(&event.status, 40)
                    } else {
                        view.status.clone()
                    };
                    view.created_at = view
                        .created_at
                        .or(Some(event.created_at).filter(|v| *v > 0));
                    view.active_children = event.active_children.or(view.active_children);
                    view.events.push(event);
                    if selected.as_deref() == Some(root.as_str()) && view.following {
                        view.offset = usize::MAX;
                    } else {
                        view.new_events = view.new_events.saturating_add(1);
                    }
                }
                self.selected = self.selected.min(self.tasks.len().saturating_sub(1));
                true
            }
            Update::Disconnected(error) => {
                self.connected = false;
                self.error = error.map(|_| "观察连接已断开".to_owned());
                true
            }
        }
    }

    fn ensure_task(&mut self, id: &str) {
        if !self.views.contains_key(id) {
            if id != UNASSIGNED || !self.tasks.is_empty() {
                self.tasks.push(id.to_owned());
            }
            self.views.insert(
                id.to_owned(),
                View {
                    following: true,
                    ..View::default()
                },
            );
        }
    }

    fn route(&mut self, event: &Activity) -> Option<String> {
        if self.views.contains_key(&event.task_id) {
            return Some(event.task_id.clone());
        }
        if let Some(root) = event
            .root_id
            .clone()
            .filter(|id| self.views.contains_key(id))
        {
            return Some(root);
        }
        if let Some(root) = event
            .parent_id
            .as_ref()
            .and_then(|parent| self.find_root(parent))
        {
            return Some(root);
        }
        // The current observe protocol has no parent/top-level ID for child events.
        // Keep them visible but never guess which concurrent task they belong to.
        self.ensure_task(UNASSIGNED);
        Some(UNASSIGNED.to_owned())
    }

    fn find_root(&self, child: &str) -> Option<String> {
        self.views.iter().find_map(|(root, view)| {
            view.events
                .iter()
                .any(|e| e.task_id == child)
                .then(|| root.clone())
        })
    }

    fn selected_id(&self) -> Option<&str> {
        self.tasks.get(self.selected).map(String::as_str)
    }

    fn key(&mut self, key: KeyEvent) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        if key.code == KeyCode::Char('q')
            || key.code == KeyCode::Esc
            || (key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c'))
        {
            return Action::Quit;
        }
        match key.code {
            KeyCode::Left | KeyCode::Char('[') => self.select(-1),
            KeyCode::Right | KeyCode::Char(']') => self.select(1),
            KeyCode::Up | KeyCode::Char('k') => self.scroll(-1),
            KeyCode::Down | KeyCode::Char('j') => self.scroll(1),
            KeyCode::PageUp => self.scroll(-10),
            KeyCode::PageDown => self.scroll(10),
            KeyCode::Home | KeyCode::Char('g') => self.scroll_to(0),
            KeyCode::End | KeyCode::Char('G') | KeyCode::Char(' ') => self.scroll_to(usize::MAX),
            KeyCode::Enter => self.expand_visible(),
            KeyCode::Char('e') => {
                if let Some(view) = self.selected_view_mut() {
                    let delegated = view
                        .events
                        .iter()
                        .filter(|e| e.r#type == "delegated")
                        .map(|e| e.seq)
                        .collect::<HashSet<_>>();
                    if delegated.iter().all(|seq| view.expanded.contains(seq)) {
                        view.expanded.clear();
                    } else {
                        view.expanded = delegated;
                    }
                }
            }
            _ => {}
        }
        Action::Redraw
    }

    fn select(&mut self, direction: isize) {
        if self.tasks.is_empty() {
            return;
        }
        let count = self.tasks.len() as isize;
        self.selected = (self.selected as isize + direction).rem_euclid(count) as usize;
        if let Some(view) = self.selected_view_mut() {
            view.new_events = 0;
            if view.following {
                view.offset = usize::MAX;
            }
        }
    }

    fn scroll(&mut self, amount: isize) {
        if let Some(view) = self.selected_view_mut() {
            view.offset = if amount < 0 {
                view.offset.saturating_sub((-amount) as usize)
            } else {
                view.offset.saturating_add(amount as usize)
            };
            view.following = false;
        }
    }

    fn scroll_to(&mut self, offset: usize) {
        if let Some(view) = self.selected_view_mut() {
            view.offset = offset;
            view.following = offset == usize::MAX;
            if view.following {
                view.new_events = 0;
            }
        }
    }

    fn expand_visible(&mut self) {
        let Some(view) = self.selected_view_mut() else {
            return;
        };
        let Some(seq) = view.visible_seq else { return };
        if view
            .events
            .iter()
            .any(|e| e.seq == seq && e.r#type == "delegated")
        {
            if !view.expanded.remove(&seq) {
                view.expanded.insert(seq);
                // Keep the start of the expanded prompt in view rather than following its tail.
                view.following = false;
            }
        }
    }

    #[cfg(test)]
    fn selected_view(&self) -> Option<&View> {
        self.views.get(self.selected_id()?)
    }
    fn selected_view_mut(&mut self) -> Option<&mut View> {
        self.views.get_mut(self.selected_id()?.to_owned().as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Action {
    None,
    Redraw,
    Quit,
}

async fn interactive(mut rx: mpsc::Receiver<Update>) -> Result<()> {
    enable_raw_mode()?;
    let mut terminal_guard = TerminalGuard;
    if let Err(error) = execute!(io::stdout(), EnterAlternateScreen, Hide) {
        terminal_guard.restore();
        return Err(error.into());
    }
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), ResetColor, Show, LeaveAlternateScreen);
        previous_hook(info);
    }));
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    let result = event_loop(&mut terminal, &mut rx).await;
    terminal.show_cursor().ok();
    terminal_guard.restore();
    result
}

struct TerminalGuard;
impl TerminalGuard {
    fn restore(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), ResetColor, Show, LeaveAlternateScreen);
    }
}
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

async fn event_loop<B: ratatui::backend::Backend<Error = io::Error>>(
    terminal: &mut Terminal<B>,
    rx: &mut mpsc::Receiver<Update>,
) -> Result<()> {
    let mut app = App::default();
    let mut events = EventStream::new();
    let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut second = tokio::time::interval(Duration::from_secs(1));
    let mut connected = true;
    terminal.clear()?;
    terminal.draw(|f| draw(f, &mut app))?;
    loop {
        let mut redraw = false;
        tokio::select! {
            update = rx.recv() => {
                match update {
                    Some(update) => { app.apply(update); redraw = true; }
                    None => { app.connected = false; redraw = true; }
                }
            }
            event = events.next() => match event {
                Some(Ok(Event::Key(key))) => if app.key(key) == Action::Quit { break } else { redraw = true; },
                Some(Ok(Event::Resize(_, _))) => redraw = true,
                Some(Ok(Event::Mouse(mouse))) => {
                    match mouse.kind {
                        MouseEventKind::ScrollUp => app.scroll(-3),
                        MouseEventKind::ScrollDown => app.scroll(3),
                        _ => {}
                    }
                    redraw = true;
                }
                Some(Err(error)) => return Err(error.into()),
                None => break,
                _ => {}
            },
            _ = second.tick() => redraw = connected,
            _ = hangup.recv() => break,
            _ = terminate.recv() => break,
        }
        if redraw {
            if !app.connected {
                terminal.clear()?;
                connected = false;
                draw_disconnected(terminal, &app)?;
            } else {
                connected = true;
                terminal.draw(|f| draw(f, &mut app))?;
            }
        }
    }
    Ok(())
}

fn draw_disconnected<B: ratatui::backend::Backend>(
    terminal: &mut Terminal<B>,
    app: &App,
) -> Result<()>
where
    B::Error: std::error::Error + Send + Sync + 'static,
{
    terminal.draw(|f| {
        let message = app.error.as_deref().unwrap_or("观察连接已断开");
        let text = vec![
            Line::from(Span::styled(
                "Alfred · 连接断开",
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
            )),
            Line::from(""),
            Line::from(message),
            Line::from("已清屏；任务仍在运行。按 q / Esc / Ctrl+C 退出。"),
        ];
        f.render_widget(Paragraph::new(text).wrap(Wrap { trim: false }), f.area());
    })?;
    Ok(())
}

fn draw(f: &mut ratatui::Frame, app: &mut App) {
    let size = f.area();
    if size.width == 0 || size.height == 0 {
        return;
    }
    let narrow = size.width < 48;
    let waiting = app.selected_id().is_some_and(|id| {
        app.views[id].waiting_on.is_some() || app.views[id].waiting_on_task_id.is_some()
    });
    let header_height = if !narrow && size.height >= 10 {
        3
    } else if waiting && size.height >= 5 {
        2
    } else {
        1
    };
    let task_height = if app.tasks.len() > 1 && size.height >= 8 {
        1
    } else {
        0
    };
    let footer_height = if size.height >= 5 { 1 } else { 0 };
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(header_height),
            Constraint::Length(task_height),
            Constraint::Min(0),
            Constraint::Length(footer_height),
        ])
        .split(size);
    draw_header(f, app, chunks[0], narrow);
    if task_height > 0 {
        draw_tasks(f, app, chunks[1]);
    }
    draw_body(f, app, chunks[2]);
    if footer_height > 0 {
        let hints = if narrow {
            "←→任务 ↑↓滚动 e展开 q退出"
        } else {
            "←/→ 任务  ↑/↓ 滚动  PgUp/PgDn 翻页  Enter 展开/收起  e 全部展开/收起  Space 最新  q 退出"
        };
        f.render_widget(
            Paragraph::new(hints).style(Style::default().fg(Color::DarkGray)),
            chunks[3],
        );
    }
}

fn draw_header(f: &mut ratatui::Frame, app: &App, area: Rect, narrow: bool) {
    let now = now_seconds();
    let text = if let Some(id) = app.selected_id() {
        let view = &app.views[id];
        let active = view.active_children.map_or_else(
            || {
                if view
                    .events
                    .iter()
                    .any(|e| matches!(e.r#type.as_str(), "delegated" | "running" | "waiting"))
                {
                    "—".to_owned()
                } else {
                    "0".to_owned()
                }
            },
            |n| n.to_string(),
        );
        let end = view.finished_at.unwrap_or(now);
        let duration = view
            .elapsed_secs
            .map(format_elapsed)
            .unwrap_or_else(|| elapsed(view.created_at, end));
        let waiting = if view.waiting_on.is_some() || view.waiting_on_task_id.is_some() {
            waiting_summary(view.waiting_on_task_id.as_deref())
        } else {
            "等待对象：无".to_owned()
        };
        if narrow || area.height < 3 {
            let mut header = format!(
                "Alfred {} {} {} {}",
                if id == UNASSIGNED {
                    "未归属".to_owned()
                } else {
                    short_id(id, 12)
                },
                localized_status(&view.status),
                duration,
                if app.connected { "在线" } else { "断线" }
            );
            if area.height > 1 {
                header.push('\n');
                header.push_str(&waiting);
            }
            header
        } else {
            format!(
                "Alfred 只读面板\n任务 {}   状态 {}   耗时 {}   活动子任务 {active}   连接 {}\n{waiting}",
                if id == UNASSIGNED {
                    "未归属（子任务；协议未提供顶层关系）"
                } else {
                    id
                },
                localized_status(&view.status),
                duration,
                if app.connected {
                    "已连接"
                } else {
                    "已断开"
                }
            )
        }
    } else if narrow {
        format!(
            "Alfred 暂无任务 {}",
            if app.connected { "在线" } else { "连接中" }
        )
    } else {
        format!(
            "Alfred 只读面板\n暂无可见任务   连接 {}",
            if app.connected {
                "等待活动"
            } else {
                "连接中"
            }
        )
    };
    let widget = Paragraph::new(text).style(
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD),
    );
    f.render_widget(widget, area);
}

fn draw_tasks(f: &mut ratatui::Frame, app: &App, area: Rect) {
    let mut spans = Vec::new();
    for (index, id) in app.tasks.iter().enumerate() {
        if index > 0 {
            spans.push(Span::raw("  "));
        }
        let view = &app.views[id];
        let name = format!(
            "{}{} {}",
            if index == app.selected { "▶" } else { " " },
            if id == UNASSIGNED {
                "未归属".to_owned()
            } else {
                short_id(id, 8)
            },
            if view.new_events > 0 {
                format!("+{}", view.new_events)
            } else {
                String::new()
            }
        );
        spans.push(Span::styled(
            name,
            if index == app.selected {
                Style::default().fg(Color::Black).bg(Color::Cyan)
            } else {
                Style::default().fg(Color::Gray)
            },
        ));
    }
    f.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn draw_body(f: &mut ratatui::Frame, app: &mut App, area: Rect) {
    let Some(id) = app.selected_id().map(str::to_owned) else {
        f.render_widget(
            Paragraph::new("等待当前分支的顶层委派…").style(Style::default().fg(Color::DarkGray)),
            area,
        );
        return;
    };
    let view = app.views.get_mut(&id).expect("selected view");
    let lines = body_lines(view, area.width);
    let total = lines.len();
    let height = area.height.saturating_sub(1) as usize;
    let max_offset = total.saturating_sub(height);
    if view.following {
        view.offset = max_offset;
    }
    view.offset = view.offset.min(max_offset);
    if view.offset == max_offset && view.following {
        view.new_events = 0;
    }
    let text = lines
        .into_iter()
        .skip(view.offset)
        .take(height)
        .collect::<Vec<_>>();
    view.visible_seq = text.iter().find_map(|line| {
        view.events
            .iter()
            .any(|event| event.seq == line.seq && event.r#type == "delegated")
            .then_some(line.seq)
    });
    let text = text.into_iter().map(|l| l.line).collect::<Vec<_>>();
    let mut block = Block::default()
        .borders(Borders::TOP)
        .border_style(Style::default().fg(Color::DarkGray))
        .title(
            Line::from(format!(
                "活动 {}/{}",
                view.offset.saturating_add(height).min(total),
                total
            ))
            .alignment(Alignment::Right),
        );
    if !view.following && view.new_events > 0 {
        block = block.title(
            Line::from(format!("↓ {} 条新活动", view.new_events))
                .style(Style::default().fg(Color::Yellow))
                .alignment(Alignment::Left),
        );
    }
    f.render_widget(Paragraph::new(text).block(block), area);
}

#[derive(Default)]
struct DisplayLine {
    line: Line<'static>,
    seq: i64,
}

fn body_lines(view: &View, width: u16) -> Vec<DisplayLine> {
    let mut lines = Vec::new();
    let mut previous_day = String::new();
    for event in &view.events {
        let timestamp = timestamp(event.created_at);
        if timestamp.day != previous_day {
            lines.push(DisplayLine {
                line: Line::from(Span::styled(
                    format!("── {} ──", timestamp.day),
                    Style::default().fg(Color::DarkGray),
                )),
                seq: event.seq,
            });
            previous_day = timestamp.day.clone();
        }
        let (prefix, color) = match event.r#type.as_str() {
            "delegated" => (
                if view.expanded.contains(&event.seq) {
                    "▼ 委派"
                } else {
                    "▶ 委派"
                },
                Color::Magenta,
            ),
            "waiting" => ("◷ 等待", Color::Yellow),
            "resumed" | "resume" => ("↻ 恢复", Color::Green),
            "running" => ("● 运行", Color::Cyan),
            "tool_started" => ("⚙ 工具", Color::Cyan),
            "tool_finished" => ("✓ 工具", Color::Green),
            "tool_failed" => ("✗ 工具", Color::Red),
            "terminal" => (
                "■ 终态",
                if is_success(&event.status) {
                    Color::Green
                } else {
                    Color::Red
                },
            ),
            _ => ("· 活动", Color::Gray),
        };
        let id = short_id(&event.task_id, 12);
        let call = event
            .call_id
            .as_deref()
            .map(|call_id| format!(" 调用 {}", display_id(call_id)))
            .unwrap_or_default();
        let header = format!(
            "{} {prefix} {id} {}{call}",
            timestamp.time,
            status_text(event)
        );
        for header in wrap_text(&header, width as usize) {
            lines.push(DisplayLine {
                line: Line::from(Span::styled(
                    header,
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                )),
                seq: event.seq,
            });
        }
        let details = match event.r#type.as_str() {
            "delegated" if view.expanded.contains(&event.seq) => terminal_prompt(&event.payload),
            "delegated" | "waiting" => event_summary(event),
            "resumed" | "resume" => "任务已恢复".to_owned(),
            "terminal" => format!("状态：{}", localized_status(&event.status)),
            "tool_started" => format!("{} · 执行中", safe_tool_summary(&event.payload)),
            "tool_finished" | "tool_failed" => format!(
                "{} · {} · {}",
                safe_tool_summary(&event.payload),
                if event.outcome.as_deref() == Some("failed") {
                    "失败"
                } else {
                    "完成"
                },
                event
                    .duration_ms
                    .map(format_duration_ms)
                    .unwrap_or_else(|| "耗时未知".to_owned())
            ),
            _ => "状态更新".to_owned(),
        };
        for wrapped in wrap_text(&details, width.saturating_sub(2) as usize) {
            lines.push(DisplayLine {
                line: Line::from(Span::styled(
                    format!("  {wrapped}"),
                    Style::default().fg(color),
                )),
                seq: event.seq,
            });
        }
    }
    if lines.is_empty() {
        let message = if view.status.is_empty() {
            "该任务暂无活动记录".to_owned()
        } else {
            format!("状态：{}", localized_status(&view.status))
        };
        lines.push(DisplayLine {
            line: Line::from(Span::styled(message, Style::default().fg(Color::DarkGray))),
            seq: 0,
        });
    }
    lines
}

fn safe_tool_summary(value: &str) -> &'static str {
    match value {
        "读取文件" => "读取文件",
        "写入文件" => "写入文件",
        "编辑文件" => "编辑文件",
        "执行命令" => "执行命令",
        "搜索工作区" => "搜索工作区",
        "等待子任务" => "等待子任务",
        "查询任务状态" => "查询任务状态",
        "取消任务" => "取消任务",
        "接收任务事件" => "接收任务事件",
        "确认任务事件" => "确认任务事件",
        _ => "其他工具",
    }
}

fn format_duration_ms(milliseconds: u64) -> String {
    if milliseconds < 1000 {
        format!("{milliseconds} 毫秒")
    } else {
        format!("{:.1} 秒", milliseconds as f64 / 1000.0)
    }
}

fn status_text(event: &Activity) -> String {
    match event.r#type.as_str() {
        "delegated" => format!("#{} 已接受", event.seq),
        "waiting" => "等待子任务".to_owned(),
        "running" => "任务运行中".to_owned(),
        "resumed" | "resume" => "任务已恢复".to_owned(),
        "tool_started" => "工具开始".to_owned(),
        "tool_finished" => "工具完成".to_owned(),
        "tool_failed" => "工具失败".to_owned(),
        "terminal" => format!("任务{}", localized_status(&event.status)),
        _ => "活动更新".to_owned(),
    }
}

fn localized_status(status: &str) -> &str {
    match status {
        "queued" => "排队中",
        "running" => "运行中",
        "waiting" => "等待中",
        "completed" => "已完成",
        "completed_with_unawaited" => "完成（有未等待子任务）",
        "needs_review" => "需检查",
        "cancelled" | "canceled" => "已取消",
        "" => "未知",
        _ => "状态更新",
    }
}

fn is_success(status: &str) -> bool {
    matches!(status, "completed" | "completed_with_unawaited" | "running")
}
fn is_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "completed_with_unawaited" | "needs_review" | "cancelled" | "canceled"
    )
}

fn clean(text: &str, limit: usize) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .take(limit)
        .collect()
}

fn terminal_prompt(text: &str) -> String {
    let mut output = String::new();
    for c in text.chars() {
        if c == '\n' || !c.is_control() {
            output.push(c);
        } else {
            output.extend(c.escape_default());
        }
    }
    output
}

fn wrap_text(text: &str, width: usize) -> Vec<String> {
    if width == 0 {
        return vec![String::new()];
    }
    let mut output = Vec::new();
    for raw_line in text.split('\n') {
        let mut line = String::new();
        let mut used = 0;
        for word in raw_line.split_inclusive(' ') {
            let word_width = UnicodeWidthStr::width(word);
            if used > 0 && used + word_width > width {
                output.push(std::mem::take(&mut line));
                used = 0;
            }
            if word_width <= width {
                line.push_str(word);
                used += word_width;
                continue;
            }
            for c in word.chars() {
                let cw = UnicodeWidthChar::width(c).unwrap_or(0);
                if used > 0 && used + cw > width {
                    output.push(std::mem::take(&mut line));
                    used = 0;
                }
                if cw <= width {
                    line.push(c);
                    used += cw;
                }
            }
        }
        output.push(line);
    }
    output
}

fn short_id(id: &str, max: usize) -> String {
    if id.chars().count() <= max {
        return id.to_owned();
    }
    let head = id.chars().take(max.saturating_sub(5)).collect::<String>();
    let tail = id
        .chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect::<String>();
    format!("{head}…{tail}")
}

fn display_id(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    hex::encode(digest)[..12].to_owned()
}

fn waiting_summary(task_id: Option<&str>) -> String {
    match task_id.filter(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())) {
        Some(id) => format!("等待对象：子任务 {}", short_id(id, 12)),
        None => "等待对象：未解析到可见子任务".to_owned(),
    }
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn elapsed(start: Option<i64>, now: i64) -> String {
    let Some(start) = start.filter(|v| *v > 0) else {
        return "—".to_owned();
    };
    format_elapsed(now.saturating_sub(start).max(0) as u64)
}

fn format_elapsed(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{}h{:02}m", seconds / 3600, seconds % 3600 / 60)
    }
}

struct Timestamp {
    day: String,
    time: String,
}
fn timestamp(epoch: i64) -> Timestamp {
    let days = epoch.div_euclid(86_400);
    let seconds = epoch.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    Timestamp {
        day: format!("{year:04}-{month:02}-{day:02} UTC"),
        time: format!(
            "{:02}:{:02}:{:02}",
            seconds / 3600,
            seconds % 3600 / 60,
            seconds % 60
        ),
    }
}

// Howard Hinnant's civil-from-days algorithm, avoiding a timezone/database dependency.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month as u32, day as u32)
}

async fn plain(rx: mpsc::Receiver<Update>) -> Result<()> {
    plain_to(rx, &mut io::stdout().lock()).await
}

async fn plain_to<W: Write>(mut rx: mpsc::Receiver<Update>, out: &mut W) -> Result<()> {
    while let Some(update) = rx.recv().await {
        match update {
            Update::Page(page) => {
                if page.gap {
                    writeln!(out, "[事件缺口；已重新同步]")?;
                }
                for event in page.events {
                    let stamp = timestamp(event.created_at).time;
                    let summary = event_summary(&event);
                    let call = event
                        .call_id
                        .as_deref()
                        .map(display_id)
                        .map(|id| format!(" 调用 {id}"))
                        .unwrap_or_default();
                    writeln!(
                        out,
                        "[{stamp}] {} {} {} {}{}",
                        short_id(&event.task_id, 12),
                        event.r#type,
                        status_text(&event),
                        summary,
                        call
                    )?;
                }
                out.flush()?;
            }
            Update::Disconnected(error) => {
                if error.is_some() {
                    writeln!(out, "[观察连接已断开]")?;
                }
                break;
            }
        }
    }
    Ok(())
}

fn event_summary(event: &Activity) -> String {
    match event.r#type.as_str() {
        "delegated" => "子任务已委派".to_owned(),
        "tool_started" => format!("{} · 执行中", safe_tool_summary(&event.payload)),
        "tool_finished" | "tool_failed" => format!(
            "{} · {} · {}",
            safe_tool_summary(&event.payload),
            if event.r#type == "tool_failed" {
                "失败"
            } else {
                "完成"
            },
            event
                .duration_ms
                .map(format_duration_ms)
                .unwrap_or_else(|| "耗时未知".to_owned())
        ),
        "waiting" => waiting_summary(event.wait_target.as_deref()),
        "resumed" | "resume" => "任务已恢复".to_owned(),
        "terminal" => format!("状态：{}", localized_status(&event.status)),
        "running" => "任务运行中".to_owned(),
        _ => "活动更新".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;

    fn event(seq: i64, task: &str, kind: &str, payload: &str, root: Option<&str>) -> Activity {
        Activity {
            seq,
            task_id: task.to_owned(),
            r#type: kind.to_owned(),
            payload: payload.to_owned(),
            created_at: 1_700_000_000 + seq,
            status: "running".to_owned(),
            root_id: root.map(str::to_owned),
            ..Activity::default()
        }
    }

    fn page(events: Vec<Activity>, snapshot: Vec<(&str, &str)>) -> Update {
        Update::Page(Page {
            events,
            snapshot: snapshot
                .into_iter()
                .map(|(id, status)| TaskStatus {
                    task_id: id.to_owned(),
                    status: status.to_owned(),
                    created_at: Some(1_700_000_000),
                    ..TaskStatus::default()
                })
                .collect(),
            next_cursor: 1,
            ..Page::default()
        })
    }

    fn buffer_text(terminal: &Terminal<TestBackend>) -> String {
        let buffer = terminal.backend().buffer();
        buffer
            .content
            .chunks(buffer.area.width as usize)
            .map(|row| row.iter().map(|c| c.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
            .replace(' ', "")
    }

    fn render(width: u16, height: u16, app: &mut App) -> String {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|f| draw(f, app)).unwrap();
        buffer_text(&terminal)
    }

    #[test]
    fn scrolling_is_per_task_and_new_events_do_not_steal_history() {
        let mut app = App::default();
        app.apply(page(
            vec![
                event(1, "a", "delegated", "A", None),
                event(2, "b", "delegated", "B", None),
            ],
            vec![("a", "running"), ("b", "running")],
        ));
        app.scroll_to(0);
        app.select(1);
        app.scroll(-5);
        let b_offset = app.selected_view().unwrap().offset;
        app.apply(page(
            vec![event(3, "a", "running", "new", None)],
            vec![("a", "running"), ("b", "running")],
        ));
        assert_eq!(
            app.views["a"].new_events,
            1,
            "tasks={:?} selected={} a={:?}",
            app.tasks,
            app.selected,
            (app.views["a"].following, app.views["a"].new_events)
        );
        assert_eq!(app.views["a"].offset, 0);
        assert_eq!(app.views["b"].offset, b_offset);
        assert!(!app.views["a"].following);
    }

    #[test]
    fn child_events_route_only_to_their_explicit_root() {
        let mut app = App::default();
        app.apply(page(
            vec![
                event(1, "root-a", "delegated", "A", None),
                event(2, "root-b", "delegated", "B", None),
            ],
            vec![("root-a", "running"), ("root-b", "running")],
        ));
        app.apply(page(
            vec![event(3, "child", "waiting", "request-1", Some("root-b"))],
            vec![("root-a", "running"), ("root-b", "running")],
        ));
        assert_eq!(app.views["root-a"].events.len(), 1);
        assert_eq!(app.views["root-b"].events.len(), 2);
        assert!(app.views["root-b"].events[1].payload.contains("request-1"));
    }

    #[test]
    fn delegated_text_expands_and_collapses_without_duplication() {
        let mut app = App::default();
        let prompt = format!(
            "  AWS_SECRET_ACCESS_KEY=demo\nhttps://user:pass@example.test\n{}\n正文末尾",
            "长正文 ".repeat(1100)
        );
        app.apply(page(
            vec![event(1, "a", "delegated", &prompt, None)],
            vec![("a", "running")],
        ));
        let collapsed = render(60, 15, &mut app);
        assert!(collapsed.contains("子任务已委派"));
        assert!(!collapsed.contains("AWS_SECRET_ACCESS_KEY"));
        app.key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let expanded = render(60, 15, &mut app);
        assert!(expanded.contains("AWS_SECRET_ACCESS_KEY=demo"));
        assert!(expanded.contains("https://user:pass@example.test"));
        app.scroll_to(usize::MAX);
        assert!(render(60, 15, &mut app).contains("正文末尾"));
        app.key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(!render(60, 15, &mut app).contains("正文末尾"));
        assert_eq!(app.views["a"].events.len(), 1);
    }

    #[test]
    fn chinese_wrap_preserves_utf8_and_respects_cell_width() {
        let lines = wrap_text("中文 混排 ascii 测试", 6);
        assert!(lines.len() > 1);
        assert!(lines
            .iter()
            .all(|line| UnicodeWidthStr::width(line.as_str()) <= 6));
        assert_eq!(lines.concat().replace(' ', ""), "中文混排ascii测试");
    }

    #[test]
    fn terminal_controls_cannot_reach_display_payload() {
        let text = terminal_prompt("ok\u{1b}[2Jsecret\u{0007}\n  next\t");
        assert_eq!(text, "ok\\u{1b}[2Jsecret\\u{7}\n  next\\t");
        assert!(!text.contains('\u{1b}'));
    }

    #[test]
    fn wide_and_narrow_layouts_keep_id_status_and_help() {
        let mut app = App::default();
        app.apply(page(
            vec![event(
                1,
                "1234567890abcdef1234567890abcdef",
                "waiting",
                "request",
                None,
            )],
            vec![("1234567890abcdef1234567890abcdef", "waiting")],
        ));
        let wide = render(100, 20, &mut app);
        let narrow = render(34, 8, &mut app);
        assert!(
            wide.contains("Alfred只读面板"),
            "tasks={:?} screen={wide:?}",
            app.tasks
        );
        assert!(wide.contains("等待中"));
        assert!(wide.contains("等待对象"));
        assert!(narrow.contains("等待中"), "screen={narrow:?}");
        assert!(narrow.contains("q退出"));
        assert!(narrow.contains("1234567"));
    }

    #[test]
    fn terminal_results_remain_after_disconnect_and_plain_mode_has_no_ansi() {
        let mut app = App::default();
        app.apply(page(
            vec![Activity {
                status: "completed".to_owned(),
                ..event(1, "a", "terminal", "completed", None)
            }],
            vec![("a", "completed")],
        ));
        app.apply(Update::Disconnected(Some("closed".to_owned())));
        assert!(!app.connected);
        assert_eq!(app.views["a"].status, "completed");
        assert_eq!(app.views["a"].events.len(), 1);
        let screen = render(70, 10, &mut app);
        assert!(screen.contains("已完成"));
        assert!(!screen.contains("\u{1b}"));
    }

    #[test]
    fn task_snapshot_renders_elapsed_active_children_and_wait_object_id() {
        let child = "0123456789abcdef".repeat(4);
        let mut waiting = event(2, "a", "waiting", "", Some("a"));
        waiting.wait_target = Some(child.clone());
        let mut page = match page(
            vec![event(1, &child, "delegated", "child prompt", Some("a")), waiting],
            vec![("a", "waiting")],
        ) {
            Update::Page(page) => page,
            _ => unreachable!(),
        };
        page.snapshot[0].active_children = Some(3);
        page.snapshot[0].elapsed_secs = Some(65);
        page.snapshot[0].waiting_on = Some("request-id-opaque".to_owned());
        page.snapshot[0].waiting_on_task_id = Some(child.clone());
        let mut app = App::default();
        app.apply(Update::Page(page));

        let screen = render(100, 12, &mut app);
        assert!(screen.contains("耗时1m05s"), "{screen}");
        assert!(screen.contains("活动子任务3"), "{screen}");
        let child_label = short_id(&child, 12);
        let target_label = format!("等待对象：子任务{child_label}");
        assert_eq!(screen.matches(&target_label).count(), 2, "{screen}");
        assert!(screen.contains(&format!("委派{child_label}")), "{screen}");
        assert!(render(34, 8, &mut app).contains(&target_label));
        assert!(!screen.contains("request-id-opaque"), "{screen}");
    }

    #[test]
    fn arbitrary_activity_text_ids_and_wait_target_never_render() {
        let secret =
            "AWS_SECRET_ACCESS_KEY=do-not-display https://user:pass@example.test/?api_key=hidden";
        let mut waiting = event(1, "a", "waiting", secret, None);
        waiting.wait_target = Some(secret.to_owned());
        let mut tool = event(2, "a", "tool_finished", secret, None);
        tool.call_id = Some(secret.to_owned());
        tool.duration_ms = Some(42);
        tool.outcome = Some("completed".to_owned());
        let mut app = App::default();
        app.apply(page(vec![waiting, tool], vec![("a", "waiting")]));
        app.views.get_mut("a").unwrap().waiting_on = Some(secret.to_owned());

        let screen = render(100, 16, &mut app);
        assert!(!screen.contains("do-not-display"));
        assert!(!screen.contains("user:pass"));
        assert!(!screen.contains("hidden"));
        assert!(!screen.contains("AWS_SECRET_ACCESS_KEY"));
        assert!(screen.contains("其他工具"));
        assert!(screen.contains("等待对象"));
    }

    #[tokio::test]
    async fn non_tty_plain_mode_emits_no_ansi_and_exits_on_disconnect() {
        let (client, server) = UnixStream::pair().unwrap();
        let server = tokio::spawn(async move {
            let (read, mut write) = server.into_split();
            let mut lines = BufReader::new(read).lines();
            let request: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(request["method"], "observe");
            let response = json!({"jsonrpc":"2.0","id":request["id"],"result":{"events":[{"seq":1,"task_id":"task","root_id":"task","type":"delegated","payload":"AWS_SECRET_ACCESS_KEY=secret https://user:pass@example.test","created_at":1700000000}],"snapshot":[{"task_id":"task","status":"running"}],"gap":false,"next_cursor":1}});
            write
                .write_all(serde_json::to_string(&response).unwrap().as_bytes())
                .await
                .unwrap();
            write.write_all(b"\n").await.unwrap();
        });
        let (tx, rx) = mpsc::channel(4);
        let polling = tokio::spawn(observe_and_wait(client, "viewer-token".into(), tx));
        let mut output = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), plain_to(rx, &mut output))
            .await
            .unwrap()
            .unwrap();
        polling.await.unwrap();
        server.await.unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("子任务已委派"));
        assert!(!output.contains("secret"));
        assert!(!output.contains("user:pass"));
        assert!(!output.contains('\u{1b}'));
    }

    #[test]
    fn enter_toggles_the_delegation_visible_in_the_viewport() {
        let mut app = App::default();
        app.apply(page(
            (1..=12)
                .map(|seq| event(seq, "a", "running", "", None))
                .chain([event(13, "a", "delegated", "展开这条指令", None)])
                .collect(),
            vec![("a", "running")],
        ));
        let _ = render(34, 8, &mut app);
        assert_eq!(app.views["a"].visible_seq, Some(13));
        app.key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(app.views["a"].expanded.contains(&13));
        let _ = render(34, 8, &mut app);
        app.key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(!app.views["a"].expanded.contains(&13));
    }

    #[test]
    fn reset_clears_old_tasks_and_keeps_new_scope() {
        let mut app = App::default();
        app.apply(page(
            vec![event(1, "old", "delegated", "old", None)],
            vec![("old", "running")],
        ));
        app.apply(Update::Page(Page {
            events: vec![event(1, "new", "running", "", None)],
            snapshot: vec![TaskStatus {
                task_id: "new".into(),
                status: "running".into(),
                ..TaskStatus::default()
            }],
            gap: true,
            reset: true,
            next_cursor: 1,
        }));
        assert!(!app.views.contains_key("old"));
        assert!(app.views.contains_key("new"));
        assert_eq!(app.selected_id(), Some("new"));
    }

    #[test]
    fn disconnected_screen_clears_previous_task_data() {
        let mut app = App::default();
        app.apply(page(
            vec![event(1, "sensitive-task", "delegated", "秘密指令", None)],
            vec![("sensitive-task", "running")],
        ));
        app.apply(Update::Disconnected(None));
        let backend = TestBackend::new(70, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        draw_disconnected(&mut terminal, &app).unwrap();
        let screen = buffer_text(&terminal);
        assert!(screen.contains("连接断开"));
        assert!(screen.contains("已清屏"));
        assert!(!screen.contains("秘密指令"));
        assert!(!screen.contains("sensitive-task"));
    }

    #[tokio::test]
    async fn viewer_wait_wakes_incremental_snapshot_without_periodic_polling() {
        let (client, server) = UnixStream::pair().unwrap();
        let server = tokio::spawn(async move {
            let (read, mut write) = server.into_split();
            let mut lines = BufReader::new(read).lines();
            let initial: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(initial["method"], "observe");
            assert_eq!(initial["params"]["cursor"], 0);
            let response = json!({"jsonrpc":"2.0","id":initial["id"],"result":{"events":[],"snapshot":[],"gap":false,"next_cursor":7}});
            write
                .write_all(serde_json::to_string(&response).unwrap().as_bytes())
                .await
                .unwrap();
            write.write_all(b"\n").await.unwrap();
            let wait: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(wait["method"], "viewer_wait");
            assert_eq!(wait["params"]["cursor"], 7);
            assert_eq!(wait["params"]["token"], "viewer-token");
            let response = json!({"jsonrpc":"2.0","id":wait["id"],"result":{"changed":true}});
            write
                .write_all(serde_json::to_string(&response).unwrap().as_bytes())
                .await
                .unwrap();
            write.write_all(b"\n").await.unwrap();
            let next: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(next["method"], "observe");
            assert_eq!(next["params"]["cursor"], 7);
            let response = json!({"jsonrpc":"2.0","id":next["id"],"result":{"events":[],"snapshot":[],"gap":false,"next_cursor":7}});
            write
                .write_all(serde_json::to_string(&response).unwrap().as_bytes())
                .await
                .unwrap();
            write.write_all(b"\n").await.unwrap();
        });
        let (tx, mut rx) = mpsc::channel(4);
        let polling = tokio::spawn(observe_and_wait(client, "viewer-token".into(), tx));
        assert!(matches!(rx.recv().await, Some(Update::Page(_))));
        assert!(matches!(rx.recv().await, Some(Update::Page(_))));
        polling.abort();
        server.await.unwrap();
    }

    #[test]
    fn quit_never_maps_to_an_engine_operation() {
        let mut app = App::default();
        assert_eq!(
            app.key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE)),
            Action::Quit
        );
        assert_eq!(
            app.key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Action::Quit
        );
    }
}
