use super::model::{Model, PAGES, clean};
use ratatui::{
    prelude::*,
    widgets::{Block, Clear, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap},
};

const BASE: Color = Color::Rgb(12, 19, 32);
const SURFACE: Color = Color::Rgb(20, 32, 51);
const EDGE: Color = Color::Rgb(53, 76, 101);
const TEXT: Color = Color::Rgb(227, 236, 248);
const MUTED: Color = Color::Rgb(151, 173, 201);
const MINT: Color = Color::Rgb(83, 227, 187);
const CYAN: Color = Color::Rgb(102, 200, 255);
const AMBER: Color = Color::Rgb(255, 192, 98);
const CORAL: Color = Color::Rgb(255, 126, 127);

fn panel(title: &str) -> Block<'_> {
    Block::bordered()
        .border_type(ratatui::widgets::BorderType::Rounded)
        .border_style(EDGE)
        .title(Span::styled(
            format!(" {title} "),
            Style::new().fg(MUTED).bold(),
        ))
}
fn summary(frame: &mut Frame, area: Rect, m: &Model) {
    let Some(data) = &m.data else { return };
    let [memory, headroom, work] = Layout::horizontal([
        Constraint::Percentage(31),
        Constraint::Percentage(38),
        Constraint::Fill(1),
    ])
    .areas(area);
    let available = format!("{} MiB", data.mem_available_mb);
    let used = data.mem_total_mb.saturating_sub(data.mem_available_mb);
    let width = memory.width.saturating_sub(6) as usize;
    let filled = (used.saturating_mul(width as u64) / data.mem_total_mb.max(1)) as usize;
    let color = if data.pressure_throttled { CORAL } else { CYAN };
    let bar = Line::from(vec![
        "  ".into(),
        "━".repeat(filled).fg(color),
        "━".repeat(width - filled).fg(EDGE),
    ]);
    frame.render_widget(
        Paragraph::new(vec![
            format!("  {available}").bold().into(),
            bar,
            format!("  {} MiB total", data.mem_total_mb)
                .fg(MUTED)
                .into(),
        ])
        .block(panel("Available RAM")),
        memory,
    );
    let chart = panel("Headroom");
    let inside = chart.inner(headroom);
    frame.render_widget(chart, headroom);
    let [value, plot] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(inside);
    frame.render_widget(
        Paragraph::new(format!("  {} MiB", data.headroom_mb)).bold(),
        value,
    );
    let points: Vec<_> = m
        .samples
        .iter()
        .rev()
        .take(plot.width.into())
        .copied()
        .collect();
    frame.render_widget(
        Sparkline::default()
            .data(&points)
            .direction(ratatui::widgets::RenderDirection::RightToLeft)
            .fg(MINT),
        plot,
    );
    let metrics = [
        ("Active", data.running.len(), MINT),
        ("Queued", data.queued.len(), AMBER),
        ("Locks", data.locks.len(), CYAN),
    ]
    .map(|(label, n, color)| {
        Line::from(vec![
            format!("  {label:<8}").fg(MUTED),
            n.to_string().fg(color).bold(),
        ])
    });
    frame.render_widget(
        Paragraph::new(metrics.to_vec()).block(panel("Workload")),
        work,
    );
}
fn table(frame: &mut Frame, area: Rect, m: &Model) {
    let (headers, widths): (&[&str], &[u16]) = match m.page {
        1 => (
            &["Session", "Active", "Queued", "Max wait", "Workers", "MiB"],
            &[30, 12, 12, 16, 14, 16],
        ),
        3 => (
            &["#", "Session", "Runner", "Wait", "Reason"],
            &[6, 22, 15, 11, 46],
        ),
        4 => (&["Lock", "Owner session", "Lease"], &[40, 30, 30]),
        _ => (
            &[
                "Session",
                "Runner",
                "State",
                "Time",
                "MiB use/res",
                "Cores",
                "W",
                "Lease",
            ],
            &[20, 13, 13, 9, 20, 10, 5, 10],
        ),
    };
    let count = if area.width < 96 && headers.len() == 8 {
        6
    } else {
        headers.len()
    };
    let columns = widths[..count]
        .iter()
        .map(|&v| Constraint::Ratio(v.into(), widths[..count].iter().sum::<u16>().into()));
    let name = match m.page {
        0 => "Active jobs",
        1 => "Sessions",
        5 => "Last seen · this view",
        n => PAGES[n],
    };
    let title = format!(
        "{name}  {}{}{}",
        m.rows.len(),
        if m.attention { "  ·  attention" } else { "" },
        if m.oldest { "  ·  longest first" } else { "" }
    );
    if m.rows.is_empty() {
        let empty = if !m.query.is_empty() || m.attention {
            "No matching rows · Esc resets filters"
        } else if m.page == 5 {
            "Leases appear here after leaving the active list"
        } else {
            "Nothing here yet"
        };
        frame.render_widget(
            Paragraph::new(format!("\n  {empty}"))
                .fg(MUTED)
                .block(panel(&title)),
            area,
        );
        return;
    }
    let rows = m.rows.iter().map(|row| {
        Row::new(row.fields.iter().take(count).map(|s| clean(s))).fg(if row.attention {
            AMBER
        } else {
            TEXT
        })
    });
    let widget = Table::new(rows, columns)
        .header(
            Row::new(headers[..count].iter().copied())
                .fg(CYAN)
                .bold()
                .bottom_margin(1),
        )
        .block(panel(&title))
        .highlight_symbol("▸ ")
        .row_highlight_style(Style::new().bg(EDGE).bold());
    let mut state = TableState::default().with_selected(Some(m.selected));
    frame.render_stateful_widget(widget, area, &mut state);
}
pub fn draw(frame: &mut Frame, m: &Model, control: bool) {
    let area = frame.area();
    frame.render_widget(Block::new().bg(BASE).fg(TEXT), area);
    if area.width < 56 || area.height < 14 {
        frame.render_widget(
            Paragraph::new("tinycorgi · resize to 56×14 · q quits")
                .wrap(Wrap { trim: true })
                .fg(AMBER),
            area,
        );
        return;
    }
    let overview = m.page == 0 && area.height >= 21 && m.data.is_some();
    let [header, tabs, cards, body, info, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(2),
        Constraint::Length(if overview { 5 } else { 0 }),
        Constraint::Fill(1),
        Constraint::Length(2),
        Constraint::Length(1),
    ])
    .areas(area);
    let (label, color) = if m.demo {
        ("DEMO", CYAN)
    } else if m.paused {
        ("PAUSED", AMBER)
    } else if m.stale {
        ("STALE · retrying", CORAL)
    } else if m.data.is_none() {
        ("CONNECTING", AMBER)
    } else if m.data.as_ref().is_some_and(|d| d.pressure_throttled) {
        ("THROTTLED", CORAL)
    } else {
        ("LIVE", MINT)
    };
    let mode = if control { "CONTROL" } else { "READ ONLY" };
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            "  ◢ tinycorgi  ".bg(MINT).fg(BASE).bold(),
            format!("  ● {label} ").fg(color).bold(),
            format!(" ·  {mode}").fg(MUTED),
        ]))
        .bg(SURFACE),
        header,
    );
    frame.render_widget(
        Tabs::new(PAGES)
            .select(m.page)
            .divider(" ")
            .fg(MUTED)
            .highlight_style(Style::new().bg(EDGE).fg(TEXT).bold()),
        tabs,
    );
    if overview {
        summary(frame, cards, m);
    }
    if m.data.is_some() {
        table(frame, body, m);
    } else {
        frame.render_widget(
            Paragraph::new(if m.stale {
                "\n  Cannot reach daemon · check `tinycorgi doctor`"
            } else {
                "\n  Connecting to local daemon…"
            })
            .block(panel("Scheduler")),
            body,
        );
    }
    let hint = if !m.searching && !m.message.is_empty() {
        format!("  {}", clean(&m.message))
    } else if m.searching || !m.query.is_empty() {
        format!(
            "  /{}{}",
            clean(&m.query),
            if m.searching { "▏" } else { "" }
        )
    } else if let Some(job) = m.data.as_ref().and_then(|d| d.queued.first()) {
        format!(
            "  Next  ·  {}  ·  {}s  ·  {}",
            clean(job.session_id.as_str()),
            job.waited_sec,
            clean(&job.reason)
        )
    } else {
        "  Queue clear".into()
    };
    frame.render_widget(
        Paragraph::new(hint)
            .fg(if m.stale { CORAL } else { AMBER })
            .wrap(Wrap { trim: false }),
        info,
    );
    frame.render_widget(
        Paragraph::new(" Tab page   ↑↓ select   ↵ details   / find   ? help   q quit")
            .fg(CYAN)
            .bg(SURFACE),
        footer,
    );
    overlay(frame, area, m);
}
fn overlay(frame: &mut Frame, area: Rect, m: &Model) {
    if let Some(text) = &m.popup {
        let width = area.width.min(80) - 4;
        let height = area.height.min(19) - 2;
        let rect = Rect::new(
            (area.width - width) / 2,
            (area.height - height) / 2,
            width,
            height,
        );
        let lines: Vec<_> = text.lines().map(|s| Line::from(clean(s))).collect();
        frame.render_widget(Clear, rect);
        frame.render_widget(
            Paragraph::new(lines)
                .fg(TEXT)
                .bg(SURFACE)
                .wrap(Wrap { trim: false })
                .block(panel("tinycorgi  ·  Esc close")),
            rect,
        );
    }
}
