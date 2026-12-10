//! Mid-stream migration: when an engine dies during a streamed completion,
//! another engine finishes it from the text the client already has
//! (chat: the sent text as a final assistant message with
//! `continue_final_message`; completions: appended to the prompt).
//!
//! Only whole SSE events reach the client, so a reply cut mid-event never
//! leaves half an event before the continuation.

use bytes::Bytes;
use serde_json::{json, Value};

/// Follows one upstream SSE stream: what was sent and whether it can resume.
pub struct Tracker {
    chat: bool,
    pending: Vec<u8>,
    sent: String,
    sent_tokens: u64,
    finished: bool,
    resumable: bool,
    id: Option<Value>,
}

impl Tracker {
    pub fn new(path: &str) -> Self {
        Self {
            chat: path.ends_with("/chat/completions"),
            pending: Vec::new(),
            sent: String::new(),
            sent_tokens: 0,
            finished: false,
            resumable: true,
            id: None,
        }
    }

    /// Takes upstream bytes, returns the whole events in them to forward.
    pub fn feed(&mut self, bytes: &[u8]) -> Bytes {
        self.pending.extend_from_slice(bytes);
        let Some(end) = self.pending.windows(2).rposition(|w| w == b"\n\n") else {
            return Bytes::new();
        };
        let events: Vec<u8> = self.pending.drain(..end + 2).collect();
        for line in events.split(|&b| b == b'\n') {
            match line.strip_prefix(b"data: ") {
                Some(b"[DONE]") => self.finished = true,
                Some(data) => {
                    if let Ok(v) = serde_json::from_slice::<Value>(data) {
                        self.note(&v);
                    }
                }
                None => {}
            }
        }
        events.into()
    }

    /// What the stream ended with but did not close (no blank line yet).
    pub fn rest(&mut self) -> Bytes {
        std::mem::take(&mut self.pending).into()
    }

    fn note(&mut self, event: &Value) {
        if self.id.is_none() && event["id"].is_string() {
            self.id = Some(event["id"].clone());
        }
        let Some(choices) = event["choices"].as_array() else { return };
        for c in choices {
            // shortcut: one choice of plain text resumes; n > 1, tool calls and
            // reasoning would need per-choice state, add when someone streams them.
            let delta = &c["delta"];
            if c["index"].as_u64().unwrap_or(0) != 0
                || !delta["tool_calls"].is_null()
                || !delta["reasoning_content"].is_null()
            {
                self.resumable = false;
            }
            let piece = if self.chat { &delta["content"] } else { &c["text"] };
            // A shape we cannot read may still have sent text: resending would repeat it.
            if (self.chat && !delta.is_object()) || (!self.chat && !piece.is_string()) {
                self.resumable = false;
            }
            if let Some(s) = piece.as_str().filter(|s| !s.is_empty()) {
                self.sent.push_str(s);
                // One streamed chunk is one token on vLLM.
                self.sent_tokens += 1;
            }
            if !c["finish_reason"].is_null() {
                self.finished = true;
            }
        }
    }

    /// The request for another engine to finish this reply; None when it
    /// already finished or cannot resume.
    pub fn continuation(&self, raw: &[u8]) -> Option<Bytes> {
        if self.finished || !self.resumable {
            return None;
        }
        if self.sent.is_empty() {
            return Some(Bytes::copy_from_slice(raw));
        }
        let mut body: Value = serde_json::from_slice(raw).ok()?;
        let o = body.as_object_mut()?;
        if self.chat {
            o.get_mut("messages")?.as_array_mut()?.push(json!({"role": "assistant", "content": self.sent}));
            o.insert("continue_final_message".into(), json!(true));
            o.insert("add_generation_prompt".into(), json!(false));
        } else {
            if o.get("echo").and_then(Value::as_bool) == Some(true) {
                return None;
            }
            let prompt = format!("{}{}", o.get("prompt")?.as_str()?, self.sent);
            o.insert("prompt".into(), json!(prompt));
        }
        for key in ["max_tokens", "max_completion_tokens"] {
            if let Some(n) = o.get(key).and_then(Value::as_u64) {
                o.insert(key.into(), json!(n.checked_sub(self.sent_tokens).filter(|&n| n > 0)?));
            }
        }
        serde_json::to_vec(&body).ok().map(Bytes::from)
    }

    /// Rewrites whole continuation events so the client sees one reply: the
    /// first engine's id, and usage that counts the sent text as completion
    /// (the second engine read it as prompt).
    pub fn relabel(&self, events: &[u8]) -> Bytes {
        let mut out = Vec::with_capacity(events.len());
        for line in events.split_inclusive(|&b| b == b'\n') {
            let parsed = line
                .strip_prefix(b"data: ")
                .and_then(|data| serde_json::from_slice::<Value>(data.trim_ascii_end()).ok());
            let Some(mut v) = parsed.filter(Value::is_object) else {
                out.extend_from_slice(line);
                continue;
            };
            if let Some(id) = &self.id {
                v["id"] = id.clone();
            }
            if let Some(u) = v.get_mut("usage").and_then(Value::as_object_mut) {
                let prompt = u.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0);
                let completion = u.get("completion_tokens").and_then(Value::as_u64).unwrap_or(0);
                let moved = self.sent_tokens.min(prompt);
                u.insert("prompt_tokens".into(), json!(prompt - moved));
                u.insert("completion_tokens".into(), json!(completion + moved));
            }
            out.extend_from_slice(b"data: ");
            out.extend_from_slice(&serde_json::to_vec(&v).unwrap_or_default());
            out.push(b'\n');
        }
        out.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(content: &str) -> String {
        format!("data: {}\n\n", json!({"choices": [{"index": 0, "delta": {"content": content}, "finish_reason": null}]}))
    }

    #[test]
    fn only_whole_events_pass_and_the_sent_text_continues_the_chat() {
        let mut t = Tracker::new("/v1/chat/completions");
        let first = chunk("Hel");
        let second = chunk("lo");
        let (a, b) = second.split_at(10);
        assert_eq!(t.feed(format!("{first}{a}").as_bytes()), first.as_bytes());
        assert_eq!(t.feed(b.as_bytes()), second.as_bytes());
        t.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\" wor");

        let raw = br#"{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":10}"#;
        let body: Value = serde_json::from_slice(&t.continuation(raw).unwrap()).unwrap();
        assert_eq!(body["messages"][1], json!({"role": "assistant", "content": "Hello"}));
        assert_eq!(body["continue_final_message"], json!(true));
        assert_eq!(body["add_generation_prompt"], json!(false));
        assert_eq!(body["max_tokens"], json!(8));
    }

    #[test]
    fn a_completion_continues_from_its_prompt_plus_the_sent_text() {
        let mut t = Tracker::new("/v1/completions");
        t.feed(b"data: {\"choices\":[{\"index\":0,\"text\":\" there\",\"finish_reason\":null}]}\n\n");
        let body: Value = serde_json::from_slice(&t.continuation(br#"{"prompt":"hi","stream":true}"#).unwrap()).unwrap();
        assert_eq!(body["prompt"], json!("hi there"));
    }

    #[test]
    fn nothing_resumes_after_a_finish_with_tool_calls_an_unknown_shape_or_no_tokens_left() {
        let raw = br#"{"messages":[],"max_tokens":1}"#;
        let mut done = Tracker::new("/v1/chat/completions");
        done.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n");
        assert!(done.continuation(raw).is_none());

        let mut tools = Tracker::new("/v1/chat/completions");
        tools.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[]}}]}\n\n");
        assert!(tools.continuation(raw).is_none());

        let mut unknown = Tracker::new("/v1/completions");
        unknown.feed(chunk("a").as_bytes());
        assert!(unknown.continuation(raw).is_none());

        let mut spent = Tracker::new("/v1/chat/completions");
        spent.feed(chunk("a").as_bytes());
        assert!(spent.continuation(raw).is_none());
    }

    #[test]
    fn the_continuation_keeps_the_first_id_and_counts_sent_text_as_completion() {
        let mut t = Tracker::new("/v1/chat/completions");
        t.feed(b"data: {\"id\":\"a\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"}}]}\n\n");
        let cont = b"data: {\"id\":\"b\",\"choices\":[],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":4,\"total_tokens\":15}}\n\ndata: [DONE]\n\n";
        let out = String::from_utf8(t.relabel(cont).to_vec()).unwrap();
        let (event, rest) = out.split_once("\n\n").unwrap();
        let v: Value = serde_json::from_str(event.strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(v["id"], json!("a"));
        assert_eq!(v["usage"], json!({"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}));
        assert_eq!(rest, "data: [DONE]\n\n");
    }

    #[test]
    fn with_nothing_sent_the_original_request_is_resent() {
        let raw = br#"{"messages":[],"max_tokens":5}"#;
        assert_eq!(Tracker::new("/v1/chat/completions").continuation(raw).unwrap(), &raw[..]);
    }
}
