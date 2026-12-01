pub fn page<T>(
    values: &[T],
    offset: usize,
    requested: Option<usize>,
    parameter: &str,
    configured: Option<usize>,
    offset_base: usize,
    render: impl Fn(&T) -> String,
) -> String {
    let start = offset.min(values.len());
    let limit = requested.into_iter().chain(configured).min();
    let end = start
        .saturating_add(limit.unwrap_or(usize::MAX))
        .min(values.len());
    let mut output = values[start..end]
        .iter()
        .map(render)
        .collect::<Vec<_>>()
        .join("\n");
    if end < values.len() {
        let name = if configured == limit {
            parameter
        } else {
            "limit"
        };
        let limit = limit.expect("a truncated page has a limit");
        let next = end + offset_base;
        output.push_str(&format!(
            "\n{}; next offset={next}]",
            marker(name, limit, values.len(), start, end)
        ));
    }
    output
}

/// Apply line and byte limits before formatting the continuation marker.
pub fn text_lines(
    text: &str,
    offset: usize,
    requested: Option<usize>,
    configured: Option<usize>,
    byte_limit: Option<usize>,
) -> String {
    let lines: Vec<_> = text.lines().collect();
    let start = offset.min(lines.len());
    let line_limit = requested.into_iter().chain(configured).min();
    let end = start
        .saturating_add(line_limit.unwrap_or(usize::MAX))
        .min(lines.len());
    let mut output = String::new();
    for (index, line) in lines[start..end].iter().enumerate() {
        let needed = output.len() + usize::from(index != 0) + line.len();
        if let Some(limit) = byte_limit.filter(|limit| needed > *limit) {
            if index == 0 {
                // This API pages by line, so report an oversized line explicitly.
                let (prefix, _) = bytes((*line).into(), Some(limit), "tool_output_bytes", false);
                return format!("{prefix}\n[line {}; next offset={}]", start + 1, start + 2);
            }
            output.push_str(&format!(
                "\n[truncated: tool_output_bytes={limit}; actual>={needed}; next offset={}]",
                start + index + 1,
            ));
            return output;
        }
        if index != 0 {
            output.push('\n');
        }
        output.push_str(line);
    }
    if end < lines.len() {
        let name = if configured == line_limit {
            "read_lines"
        } else {
            "limit"
        };
        output.push_str(&format!(
            "\n{}; next offset={}]",
            marker(name, line_limit.unwrap(), lines.len(), start, end),
            end + 1,
        ));
    }
    output
}

fn marker(name: &str, limit: usize, actual: usize, start: usize, end: usize) -> String {
    format!("[truncated: {name}={limit}; actual={actual}; retained=[{start},{end})")
}

pub fn bytes(value: String, limit: Option<usize>, name: &str, tail: bool) -> (String, bool) {
    let actual = value.len();
    let Some(limit) = limit.filter(|limit| *limit < actual) else {
        return (value, false);
    };
    let (start, end) = if tail {
        let mut start = actual - limit;
        while !value.is_char_boundary(start) {
            start += 1;
        }
        (start, actual)
    } else {
        let mut end = limit;
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        (0, end)
    };
    (
        format!(
            "{}\n{}]",
            &value[start..end],
            marker(name, limit, actual, start, end)
        ),
        true,
    )
}
