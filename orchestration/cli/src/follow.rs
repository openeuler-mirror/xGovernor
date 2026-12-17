use std::{
    collections::VecDeque,
    io::{self, IsTerminal, Write},
    time::{Duration, Instant},
};

use crate::{output, start::McpEntry};
use crossterm::{
    cursor::{Hide, MoveTo, Show},
    event::{self, Event, KeyCode, KeyModifiers},
    execute, queue,
    terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen},
};
use orchestration_mcp::{
    display::Settings,
    follow::{Follow, REFRESH},
    query::DEFAULT_LIMIT,
    RunClient,
};
use orchestration_run_manager::Result;

struct Screen;
impl Screen {
    fn open() -> io::Result<Self> {
        let screen = Self;
        terminal::enable_raw_mode()?;
        execute!(io::stdout(), EnterAlternateScreen, Hide)?;
        Ok(screen)
    }
}
impl Drop for Screen {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = terminal::disable_raw_mode();
    }
}

pub async fn run(
    client: &McpEntry,
    run: &str,
    after: Option<u64>,
    limit: Option<u32>,
) -> Result<()> {
    let agent = client
        .service
        .manager
        .solver_agent(run)?
        .map(|agent| format!("Agent  {}", agent.label()));
    let screen = io::stdin().is_terminal().then(Screen::open).transpose()?;
    let mut history = Vec::new();
    let mut cursor = after.unwrap_or(0);
    let observation = observe(
        client,
        run,
        after,
        limit.unwrap_or(DEFAULT_LIMIT),
        screen.is_some(),
        agent.as_deref(),
        &mut history,
        &mut cursor,
    );
    let result = tokio::select! {
        biased;
        signal = tokio::signal::ctrl_c() => signal.map(|()| None).map_err(Into::into),
        result = observation => result,
    };
    drop(screen);
    if let Some(agent) = agent {
        println!("{agent}");
    }
    if !history.is_empty() {
        println!("{}", history.join("\n"));
    }
    match result? {
        Some((body, elapsed)) => {
            println!("{body}");
            output::usage(client, run, &elapsed);
        }
        None => println!(
            "Detached · Run {run} · next_sequence={cursor}\nResume with: xg-go status {run}"
        ),
    }
    Ok(())
}

async fn observe(
    client: &impl RunClient,
    run: &str,
    mut after: Option<u64>,
    limit: u32,
    interactive: bool,
    agent: Option<&str>,
    history: &mut Vec<String>,
    cursor: &mut u64,
) -> Result<Option<(String, String)>> {
    let mut physical = VecDeque::new();
    let mut wrapped = 0;
    let mut last_width = None;
    let mut scroll = 0usize;
    let mut follow = Follow::terminal();
    loop {
        let history_settings = if interactive {
            tokio::task::yield_now().await;
            let (_, height) = terminal::size()?;
            // Keep history unwrapped so the terminal can reflow it on resize.
            Some(Settings {
                height: height.into(),
                width: usize::MAX,
            })
        } else {
            None
        };
        let page = follow
            .read_page_with_settings(client, run, after, limit, history_settings)
            .await?;
        *cursor = page.next_sequence;
        after = Some(page.next_sequence);
        let delay = if page.has_more {
            Duration::ZERO
        } else {
            REFRESH
        };
        if !interactive {
            if !page.text.is_empty() {
                println!("{}", page.text);
            }
            if let Some(body) = page.finished {
                return Ok(Some((body, follow.elapsed(true))));
            }
            tokio::time::sleep(delay).await;
            continue;
        }
        history.extend(page.details);
        // Reconnecting without a cursor starts at the latest known view.
        if history.is_empty() {
            history.extend(
                page.frame
                    .lines()
                    .skip(1)
                    .filter(|line| !line.is_empty())
                    .map(str::to_owned),
            );
        }
        let until = Instant::now() + delay;
        loop {
            let (width, height) = terminal::size()?;
            let mut layout = Settings {
                width: usize::from(width).max(1),
                height: usize::from(height),
            };
            let mut header = layout.rows(&page.state);
            if let Some(agent) = agent {
                header.extend(layout.rows(agent));
            }
            let header = &header[..header.len().min(layout.height.saturating_sub(2))];
            layout.height = layout.height.saturating_sub(header.len() + 1);
            if last_width != Some(layout.width) {
                last_width = Some(layout.width);
                physical.clear();
                wrapped = 0;
            }
            let previous = physical.len();
            physical.extend(history[wrapped..].iter().flat_map(|line| layout.rows(line)));
            if scroll > 0 && wrapped > 0 {
                scroll += physical.len() - previous;
            }
            wrapped = history.len();
            scroll = scroll.min(physical.len().saturating_sub(layout.height));
            let end = physical.len() - scroll;
            let start = end.saturating_sub(layout.height);
            let mut output = io::stdout().lock();
            queue!(output, MoveTo(0, 0), Clear(ClearType::All))?;
            for (idx, line) in header
                .iter()
                .chain(physical.range(start..end))
                .take(height.into())
                .enumerate()
            {
                queue!(output, MoveTo(0, idx as u16))?;
                write!(output, "{line}")?;
            }
            queue!(output, MoveTo(0, height.saturating_sub(1)))?;
            write!(output, "↑↓ / PgUp PgDn · End latest · q quit")?;
            output.flush()?;
            drop(output);
            if let Some(body) = page.finished {
                return Ok(Some((body, follow.elapsed(true))));
            }
            if !event::poll(until.saturating_duration_since(Instant::now()))? {
                break;
            }
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return Ok(None),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        return Ok(None);
                    }
                    KeyCode::Up => scroll = scroll.saturating_add(1),
                    KeyCode::Down => scroll = scroll.saturating_sub(1),
                    KeyCode::PageUp => scroll = scroll.saturating_add(layout.height),
                    KeyCode::PageDown => scroll = scroll.saturating_sub(layout.height),
                    KeyCode::Home => scroll = physical.len(),
                    KeyCode::End => scroll = 0,
                    _ => {}
                }
            }
            if Instant::now() >= until {
                break;
            }
        }
    }
}
