// [LAYER: PLUMBING]
//! Stateless secret redaction helper for logs, telemetry, and error messages.

pub fn redact_secret_text(input: &str) -> String {
    let mut out = input.to_string();
    for marker in ["Bearer ", "hv_tok_", "hv_adm_", "password=", "secret="] {
        if let Some(pos) = out.find(marker) {
            let start = pos + marker.len();
            let end = out[start..]
                .find(|c: char| c.is_whitespace() || c == '&' || c == '"' || c == '\'')
                .map(|rel| start + rel)
                .unwrap_or(out.len());
            if end > start {
                out.replace_range(start..end, "[REDACTED]");
            }
        }
    }
    out
}
