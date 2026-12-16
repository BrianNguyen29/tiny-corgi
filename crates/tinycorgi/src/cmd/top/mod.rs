//! Interactive local scheduler dashboard.
mod model;
mod view;

use super::status::snapshot;
use anyhow::{Context, ensure};
use clap::Args;
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use futures_util::StreamExt;
use model::{Model, PAGES};
use std::io::{self, IsTerminal};
use std::path::PathBuf;
use std::time::Duration;
use tinycorgi_core::store::HistoryStore;
use tinycorgi_protocol::LeaseId;
use tokio::time::{Instant, sleep_until};

#[derive(Debug, Args)]
pub struct TopArgs {
    /// Override the daemon's local IPC endpoint.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// Refresh interval in seconds.
    #[arg(long, default_value_t=1, value_parser=clap::value_parser!(u64).range(1..=5))]
    interval: u64,
    /// Show isolated example data without connecting to a daemon.
    #[arg(long, conflicts_with = "control")]
    demo: bool,
    /// Allow confirmed cancellation of active jobs in the current session.
    #[arg(long)]
    control: bool,
    /// Matching history database for on-demand diagnosis.
    #[arg(long)]
    db: Option<PathBuf>,
    /// Matching detached job directory for on-demand log tails.
    #[arg(long)]
    jobs_dir: Option<PathBuf>,
}
struct Restore;
impl Drop for Restore {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

pub async fn execute(args: TopArgs) -> anyhow::Result<i32> {
    let mut model = if args.demo {
        Model::demo()
    } else {
        Model::default()
    };
    if !io::stdout().is_terminal() {
        if args.demo {
            println!("{}", preview(&model, 100, 25));
        } else {
            let status = snapshot(args.socket.as_deref(), None).await?;
            super::status::write_snapshot(io::stdout().lock(), &status)?;
        }
        return Ok(0);
    }
    let _restore = Restore;
    let mut terminal = ratatui::try_init()?;
    let mut events = EventStream::new();
    let mut next = Instant::now();
    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    loop {
        terminal.draw(|frame| view::draw(frame, &model, args.control))?;
        // The query stays pinned across input and resize events. Never queue refreshes.
        let deadline = next;
        let refresh = async {
            sleep_until(deadline).await;
            snapshot(args.socket.as_deref(), None).await
        };
        tokio::pin!(refresh);
        let enabled = !model.demo && !model.paused;
        loop {
            tokio::select! {
                result=&mut signal=>{result?;return Ok(0);},
                result=&mut refresh,if enabled=>{
                    match result {
                        Ok(status)=>{
                            if model.stale {model.message.clear();}
                            model.update(status);
                        },
                        Err(error)=>{model.stale=true;model.message=error.to_string();model.confirm=None;model.popup=None;}
                    }
                    let backoff=model.stale||model.data.as_ref().is_some_and(|d|d.pressure_throttled);
                    next=Instant::now()+Duration::from_secs(if backoff{5}else{args.interval});
                    break;
                },
                event=events.next()=>{
                    let Some(event)=event else {return Ok(0)};
                    match event? {
                        Event::Key(key) if key.kind==KeyEventKind::Press=>match input(&mut model,key,&args).await? {
                            Action::Quit=>return Ok(0),
                            Action::Refresh=>{next=Instant::now();break;},
                            Action::Draw=>{}
                        },
                        Event::Resize(..)=>{},
                        _=>continue,
                    }
                    terminal.draw(|frame|view::draw(frame,&model,args.control))?;
                }
            }
        }
    }
}
fn preview(model: &Model, width: u16, height: u16) -> String {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height))
        .expect("infallible test backend");
    terminal
        .draw(|frame| view::draw(frame, model, false))
        .expect("infallible frame");
    let buffer = terminal.backend().buffer();
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}
enum Action {
    Quit,
    Refresh,
    Draw,
}
const HELP: &str = "Tab / ← →   switch page     ↑ ↓    select\nEnter       details         Esc    close / clear\n/           find            f      attention only\ns           longest first   Space  pause / resume\nr           refresh         q      quit\ny           copy lease ID via OSC 52\ne           diagnosis       l      detached log\nx           cancel with --control and confirmation\n\nAgents group jobs by session ID. CPU is in cores.\nW counts workers. A dash means unavailable.";
async fn input(m: &mut Model, key: KeyEvent, args: &TopArgs) -> anyhow::Result<Action> {
    use KeyCode::{BackTab, Backspace, Char, Down, Enter, Esc, Left, Right, Tab, Up};
    let code = key.code;
    if (code == Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
        || (code == Char('q') && !m.searching)
    {
        return Ok(Action::Quit);
    }
    if m.popup.is_some() {
        return Ok(popup_input(m, code, args).await);
    }
    if m.searching {
        match code {
            Esc => {
                m.searching = false;
                m.query.clear();
            }
            Enter => m.searching = false,
            Backspace => {
                m.query.pop();
            }
            Char(c) if m.query.len() < 128 && !c.is_control() => m.query.push(c),
            _ => {}
        }
        m.rebuild();
        return Ok(Action::Draw);
    }
    if !m.stale {
        m.message.clear();
    }
    match code {
        Tab | Right => m.change_page(m.page + 1),
        BackTab | Left => m.change_page(m.page + PAGES.len() - 1),
        Up => m.selected = m.selected.saturating_sub(1),
        Down => m.selected = (m.selected + 1).min(m.rows.len().saturating_sub(1)),
        Char('/') => m.searching = true,
        Char('f') => {
            m.attention = !m.attention;
            m.rebuild();
        }
        Char('s') => {
            m.oldest = !m.oldest;
            m.rebuild();
        }
        Char(' ') => {
            m.paused = !m.paused;
            return Ok(Action::Refresh);
        }
        Char('r') if !m.paused => return Ok(Action::Refresh),
        Char('?') => m.popup = Some(HELP.into()),
        Enter => m.popup = m.details(),
        Esc => {
            m.query.clear();
            m.attention = false;
            m.rebuild();
        }
        Char('x' | 'e' | 'l' | 'y') => {
            let Some(id) = m.selected_lease().cloned() else {
                m.message = "Select a lease first".into();
                return Ok(Action::Draw);
            };
            match code {
                Char('x') if args.control && can_cancel(m, &id) => {
                    m.popup = Some(format!(
                        "Cancel {id}?\n\ny    request cancellation in this session\nEsc  dismiss"
                    ));
                    m.confirm = Some(id);
                }
                Char('x') => m.message = "Requires --control and a live active lease".into(),
                Char('y') => {
                    crossterm::execute!(
                        io::stdout(),
                        crossterm::clipboard::CopyToClipboard::to_clipboard_from(id.as_str())
                    )?;
                    m.message = "Copy requested via OSC 52".into();
                }
                _ if m.demo => m.message = "Local records unavailable in demo".into(),
                _ => {
                    let db = args.db.clone();
                    let jobs = args.jobs_dir.clone();
                    let custom =
                        args.socket.is_some() || std::env::var_os("TINYCORGI_SOCKET").is_some();
                    let result = tokio::task::spawn_blocking(move || {
                        lookup(&id, code == Char('l'), db, jobs.as_deref(), custom)
                    })
                    .await?;
                    m.popup = Some(result.unwrap_or_else(|e| e.to_string()));
                }
            }
        }
        _ => {}
    }
    Ok(Action::Draw)
}
fn can_cancel(m: &Model, id: &LeaseId) -> bool {
    !m.demo
        && !m.stale
        && !m.paused
        && m.page != 5
        && m.selected_lease() == Some(id)
        && m.data.as_ref().is_some_and(|data| {
            data.running
                .iter()
                .any(|job| &job.lease_id == id && job.cleanup.is_none())
        })
}
fn lookup(
    id: &LeaseId,
    logs: bool,
    db: Option<PathBuf>,
    jobs: Option<&std::path::Path>,
    custom: bool,
) -> anyhow::Result<String> {
    if !logs {
        ensure!(!custom || db.is_some(), "Specify --db for this endpoint");
        let store =
            HistoryStore::open_read_only(&db.unwrap_or_else(HistoryStore::default_db_path))?;
        let record = store
            .get_diagnosis(id.as_str())?
            .context("No diagnosis recorded for this lease")?;
        return Ok(format!(
            "{id}\n{}\n{}",
            record.classification.as_str(),
            record.recommended_action.message
        ));
    }
    ensure!(
        !custom || jobs.is_some(),
        "Specify --jobs-dir for this endpoint"
    );
    let store = crate::jobs::JobStore::resolve(jobs);
    for item in std::fs::read_dir(store.root())?.take(256) {
        let item = item?;
        let name = item.file_name();
        let Some(job) = name.to_str().filter(|s| crate::jobs::valid_job_id(s)) else {
            continue;
        };
        if item.file_type()?.is_dir()
            && store
                .load(job)
                .is_ok_and(|s| s.lease_id.as_deref() == Some(id.as_str()))
        {
            return store.tail_log(job, 10);
        }
    }
    anyhow::bail!("No matching detached job in first 256 entries")
}

async fn popup_input(m: &mut Model, code: KeyCode, args: &TopArgs) -> Action {
    use KeyCode::{Char, Enter, Esc};
    if let Some(id) = m.confirm.take() {
        m.popup = None;
        if code == Char('y') && args.control && can_cancel(m, &id) {
            m.message = match super::cancel::request(
                id.clone(),
                args.socket.as_deref(),
                false,
                "dashboard cancellation".into(),
            )
            .await
            {
                Ok(Ok(())) => format!("Cancellation requested · {id}"),
                Ok(Err((reason, _))) => format!("Rejected · {reason}"),
                Err(error) => error.to_string(),
            };
            return Action::Refresh;
        }
        m.message = "Cancellation dismissed".into();
    } else if matches!(code, Esc | Enter | Char('?')) {
        m.popup = None;
    }
    Action::Draw
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn layouts_survive_resizes_and_untrusted_runner_text() {
        let mut m = Model::demo();
        let mut data = m.data.clone().expect("fixture");
        let mut job = data.running[0].clone();
        job.runner = "\x1b[2J試験\u{202e}".into();
        for count in [0, 1, 100] {
            data.running = (0..count)
                .map(|i| {
                    job.lease_id = format!("test_{i}").parse().expect("id");
                    job.clone()
                })
                .collect();
            m.update(data.clone());
            for (w, h) in [(120, 36), (80, 24), (56, 14), (25, 8)] {
                for page in 0..PAGES.len() {
                    m.change_page(page);
                    let screen = preview(&m, w, h);
                    assert!(screen.contains("tinycorgi"));
                    assert!(!screen.contains(['\x1b', '\u{202e}']));
                }
            }
        }
    }
    #[test]
    fn selection_tracks_lease_and_never_redirects_confirmation() {
        let mut m = Model::demo();
        let id = m.selected_lease().expect("lease").clone();
        assert!(!can_cancel(&m, &id));
        m.demo = false;
        m.stale = true;
        assert!(!can_cancel(&m, &id));
        let mut data = m.data.clone().expect("snapshot");
        data.running.reverse();
        m.update(data.clone());
        assert!(can_cancel(&m, &id));
        data.running.pop();
        m.update(data);
        assert!(!can_cancel(&m, &id));
        m.change_page(5);
        assert_eq!(m.selected_lease(), Some(&id));
        assert!(!can_cancel(&m, &id));
        m.query = "no-match".into();
        m.rebuild();
        assert!(m.rows.is_empty());
    }
    #[test]
    fn bounded_history_and_session_counts() {
        let mut m = Model::demo();
        m.change_page(1);
        assert_eq!(m.rows.len(), 5);
        let mut data = m.data.clone().expect("snapshot");
        for i in 0..140 {
            data.running[0].lease_id = format!("tc_{i}").parse().expect("id");
            m.update(data.clone());
        }
        assert_eq!((m.history.len(), m.samples.len()), (120, 120));
    }
}
