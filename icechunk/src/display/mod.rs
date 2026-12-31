pub mod ancestry_graph;
mod ansi;
mod svg;

pub use ancestry_graph::AncestryGraph;

/// The first line of `msg`, cut to at most `max_chars` characters.
fn truncate_message(msg: &str, max_chars: usize) -> String {
    let first_line = msg.lines().next().unwrap_or("");
    if first_line.chars().count() <= max_chars {
        first_line.to_string()
    } else {
        first_line
            .chars()
            .take(max_chars.saturating_sub(3))
            .chain("...".chars())
            .collect()
    }
}
