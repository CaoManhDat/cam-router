//! Request normalization: the routing text and model of a request body, for
//! every API shape we proxy (chat, completions, Anthropic messages,
//! Responses, embeddings). The policy hashes the text into its own prefix
//! block chain; the body itself is proxied untouched.

use serde_json::Value;

/// Extracts stream mode, routing text, and the optional non-empty model id
/// while leaving the proxied body untouched. Unknown or malformed shapes
/// return `None` so the handler can fail open.
pub fn prompt_for(path: &str, raw: &[u8]) -> Option<(bool, String, Option<String>)> {
    match path {
        "/v1/chat/completions" => {
            // Content may be a string, parts (text, images) or null (an
            // assistant turn that only calls tools); tool calls are hashed.
            let body: Value = serde_json::from_slice(raw).ok()?;
            let parts: Vec<String> = body
                .get("messages")?
                .as_array()?
                .iter()
                .flat_map(|m| {
                    let calls = m.get("tool_calls").map(block_text);
                    m.get("content").and_then(text_content).into_iter().chain(calls)
                })
                .collect();
            Some((stream_of(&body), parts.join("\n"), model_of(&body)))
        }
        "/v1/completions" => {
            let body: Value = serde_json::from_slice(raw).ok()?;
            let prompt = match body.get("prompt")? {
                Value::String(s) => s.as_str(),
                Value::Array(prompts) => prompts.first()?.as_str()?,
                _ => return None,
            };
            // Full text, like chat: the policy hashes its own block chain.
            Some((stream_of(&body), prompt.to_string(), model_of(&body)))
        }
        "/v1/messages" => {
            let body: Value = serde_json::from_slice(raw).ok()?;
            let mut parts = Vec::new();
            if let Some(system) = body.get("system") {
                parts.push(text_content(system)?);
            }
            for message in body.get("messages")?.as_array()? {
                parts.push(text_content(message.get("content")?)?);
            }
            // Chat normalization ignores roles; doing the same here makes the
            // same conversation produce the same prefix chain through either API.
            Some((stream_of(&body), parts.join("\n"), model_of(&body)))
        }
        "/v1/responses" => {
            // `instructions` + `input` (a string, or message items), in order,
            // so a resent conversation keeps its prefix chain.
            let body: Value = serde_json::from_slice(raw).ok()?;
            let mut parts = Vec::new();
            if let Some(Value::String(s)) = body.get("instructions") {
                parts.push(s.clone());
            }
            match body.get("input")? {
                Value::Array(items) => {
                    parts.extend(items.iter().filter_map(|i| text_content(i.get("content")?)))
                }
                input => parts.push(text_content(input)?),
            }
            Some((stream_of(&body), parts.join("\n"), model_of(&body)))
        }
        "/v1/embeddings" => {
            let body: Value = serde_json::from_slice(raw).ok()?;
            let text = match body.get("input")? {
                Value::String(s) => s.clone(),
                Value::Array(inputs) => inputs.first()?.as_str()?.to_string(),
                _ => return None,
            };
            Some((false, text, model_of(&body)))
        }
        _ => None,
    }
}

/// Requested output tokens (`max_tokens`, or OpenAI's newer
/// `max_completion_tokens`), 0 when absent or unparsable. Engines reserve
/// prompt + this against `max_model_len`, so routing must too.
/// A non-empty `cache_salt` (vLLM): the request's KV is private to its salt.
pub fn cache_salt(raw: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Salt {
        cache_salt: Option<String>,
    }
    serde_json::from_slice::<Salt>(raw).ok().and_then(|s| s.cache_salt).filter(|s| !s.is_empty())
}

pub fn output_budget(raw: &[u8]) -> u64 {
    #[derive(serde::Deserialize)]
    struct Budget {
        max_tokens: Option<u64>,
        max_completion_tokens: Option<u64>,
    }
    serde_json::from_slice::<Budget>(raw)
        .ok()
        .and_then(|b| b.max_completion_tokens.or(b.max_tokens))
        .unwrap_or(0)
}

fn model_of(body: &Value) -> Option<String> {
    body.get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
}

fn stream_of(body: &Value) -> bool {
    body.get("stream").and_then(Value::as_bool).unwrap_or(false)
}

/// Routing text of a content value: a string, or blocks in order. Text
/// blocks give their text; any other block (image, audio, file, tool call)
/// gives a short hash of itself, so the same text with a different image
/// is a different prefix and never counts as a cache hit.
fn text_content(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Array(blocks) => Some(blocks.iter().map(block_text).collect::<Vec<_>>().join("\n")),
        _ => None,
    }
}

fn block_text(block: &Value) -> String {
    // `text` (chat, Anthropic) or `input_text` (Responses API).
    match (block.get("type").and_then(Value::as_str), block.get("text").and_then(Value::as_str)) {
        (Some("text" | "input_text"), Some(text)) => text.to_string(),
        _ => {
            let hash = blake3::hash(block.to_string().as_bytes()).to_hex();
            format!("<|block:{}|>", &hash[..16])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cache_salt_detected_only_when_non_empty() {
        assert_eq!(cache_salt(br#"{"cache_salt":"t1","messages":[]}"#).as_deref(), Some("t1"));
        assert_eq!(cache_salt(br#"{"cache_salt":"","messages":[]}"#), None);
        assert_eq!(cache_salt(br#"{"messages":[]}"#), None);
    }

    #[test]
    fn responses_joins_instructions_and_input_items() {
        let raw = br#"{"model":"m","instructions":"Be terse","stream":true,
            "input":[{"role":"user","content":"Hi"},{"role":"user","content":[{"type":"input_text","text":"More"}]}]}"#;
        let (stream, text, model) = prompt_for("/v1/responses", raw).unwrap();
        assert_eq!((stream, text.as_str(), model.as_deref()), (true, "Be terse\nHi\nMore", Some("m")));
        let (_, text, _) = prompt_for("/v1/responses", br#"{"model":"m","input":"plain"}"#).unwrap();
        assert_eq!(text, "plain");
    }

    #[test]
    fn embeddings_routes_on_first_input() {
        let (stream, text, _) = prompt_for("/v1/embeddings", br#"{"model":"e","input":["a","b"]}"#).unwrap();
        assert_eq!((stream, text.as_str()), (false, "a"));
    }

    #[test]
    fn chat_with_text_parts_matches_plain_string() {
        let plain = br#"{"model":"m1","messages":[{"role":"system","content":"Be terse"},{"role":"user","content":"Hello"}],"stream":true}"#;
        let parts = br#"{"model":"m1","messages":[{"role":"system","content":[{"type":"text","text":"Be terse"}]},{"role":"user","content":[{"type":"text","text":"Hello"}]}],"stream":true}"#;
        let want = Some((true, "Be terse\nHello".to_string(), Some("m1".to_string())));
        assert_eq!(prompt_for("/v1/chat/completions", plain), want);
        assert_eq!(prompt_for("/v1/chat/completions", parts), want);
    }

    #[test]
    fn completions_string_uses_full_prompt() {
        let raw = serde_json::to_vec(&json!({"model": "", "prompt": "x".repeat(600)})).unwrap();
        assert_eq!(
            prompt_for("/v1/completions", &raw),
            Some((false, "x".repeat(600), None))
        );
    }

    #[test]
    fn completions_array_uses_first_prompt() {
        let raw = br#"{"model":"m2","prompt":["first","second"],"stream":true}"#;
        assert_eq!(
            prompt_for("/v1/completions", raw),
            Some((true, "first".to_string(), Some("m2".to_string())))
        );
    }

    #[test]
    fn messages_accepts_system_string() {
        let raw = br#"{"model":"m3","system":"Be terse","messages":[{"role":"user","content":"Hello"}]}"#;
        assert_eq!(
            prompt_for("/v1/messages", raw),
            Some((false, "Be terse\nHello".to_string(), Some("m3".to_string())))
        );
    }

    #[test]
    fn images_are_part_of_the_prefix() {
        let msg = |url: &str| {
            serde_json::to_vec(&json!({"model": "m3", "messages": [{"role": "user", "content": [
                {"type": "text", "text": "What is this?"},
                {"type": "image", "source": {"type": "url", "url": url}}
            ]}]}))
            .unwrap()
        };
        let text = |raw: Vec<u8>| prompt_for("/v1/messages", &raw).unwrap().1;
        assert!(text(msg("a.png")).starts_with("What is this?\n<|block:"));
        assert_eq!(text(msg("a.png")), text(msg("a.png")));
        assert_ne!(text(msg("a.png")), text(msg("b.png")), "same text, other image");
    }

    #[test]
    fn chat_parses_image_parts_and_tool_call_turns() {
        let raw = br#"{"model":"vl","messages":[
            {"role":"user","content":[{"type":"text","text":"Hi"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]},
            {"role":"assistant","content":null,"tool_calls":[{"id":"1","type":"function","function":{"name":"f","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"1","content":"ok"}
        ]}"#;
        let (_, text, model) = prompt_for("/v1/chat/completions", raw).unwrap();
        assert_eq!(model.as_deref(), Some("vl"));
        assert_eq!(text.matches("<|block:").count(), 2, "image and tool call: {text}");
        assert!(text.starts_with("Hi\n<|block:") && text.ends_with("|>\nok"), "{text}");
    }

    #[test]
    fn equivalent_chat_and_messages_prompts_match() {
        let chat = br#"{"messages":[{"role":"system","content":"Be terse"},{"role":"user","content":"Hello"},{"role":"assistant","content":"Hi"}]}"#;
        let messages = br#"{"system":"Be terse","messages":[{"role":"user","content":[{"type":"text","text":"Hello"}]},{"role":"assistant","content":"Hi"}]}"#;
        let chat_prompt = prompt_for("/v1/chat/completions", chat).unwrap().1;
        let messages_prompt = prompt_for("/v1/messages", messages).unwrap().1;
        assert_eq!(chat_prompt, messages_prompt);
        assert_eq!(chat_prompt, "Be terse\nHello\nHi");
    }

    #[test]
    fn unknown_paths_and_bad_bodies_have_no_prompt() {
        assert_eq!(prompt_for("/v1/unknown", br#"{"prompt":"hi"}"#), None);
        assert_eq!(output_budget(br#"{"max_tokens":512,"messages":[]}"#), 512);
        assert_eq!(output_budget(br#"{"max_tokens":9,"max_completion_tokens":64}"#), 64);
        assert_eq!(output_budget(br#"{"prompt":"hi"}"#), 0);
        assert_eq!(output_budget(b"{"), 0);
        assert_eq!(prompt_for("/v1/chat/completions", b"{"), None);
        assert_eq!(prompt_for("/v1/completions", br#"{"prompt":42}"#), None);
        assert_eq!(prompt_for("/v1/messages", br#"{"messages":42}"#), None);
    }
}
