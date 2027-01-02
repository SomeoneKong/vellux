use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use vellux_core::normalize_path_for_hash;

use crate::file_state::FileReadTracker;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ReadSlice {
    pub path: PathBuf,
    pub start_line: usize,
    pub end_line: usize,
    pub total_lines: usize,
    pub content: String,
    pub truncated: bool,
    pub unchanged_elided: bool,
}

/// Ensures `target` resolves inside `sandbox_root` without escaping via `..` or symlinks.
pub fn ensure_within_sandbox(sandbox_root: &Path, target: &Path) -> io::Result<PathBuf> {
    let canon_root = dunce::canonicalize(sandbox_root)?;
    let canon_target = dunce::canonicalize(target)?;
    let norm_root = normalize_path_for_hash(&canon_root);
    let norm_target = normalize_path_for_hash(&canon_target);

    if norm_target == norm_root
        || norm_target
            .strip_prefix(&norm_root)
            .is_some_and(|rest| rest.starts_with('/'))
    {
        Ok(canon_target)
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "path `{}` escapes allowed sandbox root `{}`",
                target.display(),
                sandbox_root.display()
            ),
        ))
    }
}

/// Structured paginated `Read` tool honoring sandbox root, file-type dispatch (`.ipynb` cells,
/// plain text), and optional repeat-read elision when unchanged & still visible.
pub fn read_file_slice(
    sandbox_root: &Path,
    target: &Path,
    start_line: usize,
    max_lines: usize,
    max_bytes: usize,
) -> io::Result<ReadSlice> {
    read_file_tracked(
        sandbox_root,
        target,
        start_line,
        max_lines,
        max_bytes,
        0,
        None,
    )
}

pub fn read_file_tracked(
    sandbox_root: &Path,
    target: &Path,
    start_line: usize,
    max_lines: usize,
    max_bytes: usize,
    turn_index: u64,
    tracker: Option<&mut FileReadTracker>,
) -> io::Result<ReadSlice> {
    let resolved = ensure_within_sandbox(sandbox_root, target)?;
    let ext = resolved
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    if ext.as_deref() == Some("pdf") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "PDF reading is not supported in this Vellux build; extract or convert the PDF to text/markdown first",
        ));
    }
    let raw_bytes = fs::read(&resolved)?;

    if ext.as_deref() == Some("ipynb") {
        let formatted = render_notebook_cells(&raw_bytes)?;
        let lines: Vec<&str> = formatted.lines().collect();
        let slice = slice_lines(&resolved, &lines, start_line, max_lines, max_bytes, false);
        if let Some(t) = tracker {
            t.record_read(
                sandbox_root,
                &resolved,
                &raw_bytes,
                (slice.start_line, slice.end_line),
                slice.truncated,
                turn_index,
            );
        }
        return Ok(slice);
    }

    let text = String::from_utf8(raw_bytes.clone()).map_err(|err| {
        io::Error::new(io::ErrorKind::InvalidData, format!("non-UTF-8 file: {err}"))
    })?;
    let lines: Vec<&str> = text.lines().collect();
    let total_lines = lines.len();
    let req_start = if total_lines == 0 {
        0
    } else {
        start_line.max(1).min(total_lines)
    };
    let req_end = if total_lines == 0 {
        0
    } else {
        req_start.saturating_add(max_lines.max(1) - 1).min(total_lines)
    };

    if let Some(t) = tracker.as_deref()
        && t.is_unchanged_and_visible(&resolved, &raw_bytes, (req_start, req_end))
    {
        return Ok(ReadSlice {
            path: resolved,
            start_line: req_start,
            end_line: req_end,
            total_lines,
            content: "[File unchanged since last read in current window]".to_string(),
            truncated: req_end < total_lines,
            unchanged_elided: true,
        });
    }

    let slice = slice_lines(&resolved, &lines, start_line, max_lines, max_bytes, false);
    if let Some(t) = tracker {
        t.record_read(
            sandbox_root,
            &resolved,
            &raw_bytes,
            (slice.start_line, slice.end_line),
            slice.truncated,
            turn_index,
        );
    }
    Ok(slice)
}

fn slice_lines(
    resolved: &Path,
    lines: &[&str],
    start_line: usize,
    max_lines: usize,
    max_bytes: usize,
    unchanged_elided: bool,
) -> ReadSlice {
    let total_lines = lines.len();
    let start_idx = start_line.saturating_sub(1).min(total_lines);
    let limit = max_lines.max(1);
    let mut out = String::new();
    let mut end_idx = start_idx;
    let mut truncated = false;

    for (offset, line) in lines[start_idx..].iter().take(limit).enumerate() {
        let line_no = start_idx + offset + 1;
        let formatted = format!("{line_no:>6} | {line}\n");
        if max_bytes > 0 && out.len().saturating_add(formatted.len()) > max_bytes {
            truncated = true;
            break;
        }
        out.push_str(&formatted);
        end_idx = line_no;
    }

    if end_idx < total_lines {
        truncated = true;
    }

    ReadSlice {
        path: resolved.to_path_buf(),
        start_line: if total_lines == 0 { 0 } else { start_idx + 1 },
        end_line: end_idx,
        total_lines,
        content: out,
        truncated,
        unchanged_elided,
    }
}

/// Renders a Jupyter `.ipynb` file into structured read-only cell blocks with source & text outputs.
fn render_notebook_cells(bytes: &[u8]) -> io::Result<String> {
    let json: Value = serde_json::from_slice(bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, format!("invalid ipynb: {err}")))?;
    let cells = json
        .get("cells")
        .and_then(Value::as_array)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "ipynb missing `cells` array"))?;

    let mut out = String::new();
    for (idx, cell) in cells.iter().enumerate() {
        let cell_type = cell
            .get("cell_type")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        out.push_str(&format!("### Cell {idx} ({cell_type})\n"));
        if let Some(src) = cell.get("source") {
            match src {
                Value::Array(arr) => {
                    for line in arr {
                        if let Some(s) = line.as_str() {
                            out.push_str(s);
                        }
                    }
                    if !out.ends_with('\n') {
                        out.push('\n');
                    }
                }
                Value::String(s) => {
                    out.push_str(s);
                    if !out.ends_with('\n') {
                        out.push('\n');
                    }
                }
                _ => {}
            }
        }
        if let Some(outputs) = cell.get("outputs").and_then(Value::as_array)
            && !outputs.is_empty()
        {
            out.push_str("-- output --\n");
            for item in outputs {
                if let Some(text) = item.get("text").and_then(Value::as_array) {
                    for line in text {
                        if let Some(s) = line.as_str() {
                            out.push_str(s);
                        }
                    }
                } else if let Some(plain) = item
                    .get("data")
                    .and_then(|d| d.get("text/plain"))
                    .and_then(Value::as_array)
                {
                    for line in plain {
                        if let Some(s) = line.as_str() {
                            out.push_str(s);
                        }
                    }
                }
            }
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push('\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_paginated_slice_notebook_and_repeat_elision() -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let inside_file = root.path().join("demo.txt");
        let outside_file = outside.path().join("secret.txt");
        let nb_file = root.path().join("analysis.ipynb");
        fs::write(&inside_file, "a\nb\nc\nd\n")?;
        fs::write(&outside_file, "nope")?;
        fs::write(
            &nb_file,
            r#"{"cells":[{"cell_type":"code","source":["print(42)\n"],"outputs":[{"text":["42\n"]}]}]}"#,
        )?;

        let mut tracker = FileReadTracker::default();
        let slice = read_file_tracked(root.path(), &inside_file, 2, 2, 4096, 1, Some(&mut tracker))?;
        assert_eq!(slice.start_line, 2);
        assert_eq!(slice.end_line, 3);
        assert!(slice.truncated);
        assert!(!slice.unchanged_elided);

        // Repeat read of same range in same window elides body
        let repeat = read_file_tracked(root.path(), &inside_file, 2, 2, 4096, 2, Some(&mut tracker))?;
        assert!(repeat.unchanged_elided);

        // Notebook structured read-only
        let nb = read_file_slice(root.path(), &nb_file, 1, 50, 4096)?;
        assert!(nb.content.contains("Cell 0 (code)"));
        assert!(nb.content.contains("print(42)"));

        assert!(read_file_slice(root.path(), &outside_file, 1, 10, 4096).is_err());
        Ok(())
    }
}
