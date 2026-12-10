//! Optional HF tokenizer for token-true block boundaries.
//!
//! Default (no `TOKENIZER_PATH`): char-ratio fallback preserves current
//! behavior byte-for-byte. When set, the prompt is tokenized and chunked
//! into `VLLM_BLOCK_IDS`-token blocks (default 16, vLLM's KV block size)
//! and the chain hashes token-ID bytes instead of chars. Mock and router
//! share this module, so hashes stay identical on both sides.

use std::sync::OnceLock;

/// Token IDs per block: vLLM's KV block size. Env `VLLM_BLOCK_IDS`
/// overrides for non-default fleets (events carry the real size, which
/// wins on the apply path; this only sizes the routing-side chunking).
pub fn block_ids() -> usize {
    std::env::var("VLLM_BLOCK_IDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(16)
}

static TOKENIZER: OnceLock<Option<tokenizers::Tokenizer>> = OnceLock::new();

/// Load once from `TOKENIZER_PATH` (called at startup in both binaries).
/// Empty/unset = fallback. Failure = warn-once + fallback (never fatal).
pub fn init_from_env() {
    let path = std::env::var("TOKENIZER_PATH").ok().filter(|s| !s.is_empty());
    let tok = path.and_then(|p| match load(&p) {
        Ok(t) => Some(t),
        Err(e) => {
            tracing::warn!(path = %p, error = %e, "tokenizer load failed, char fallback");
            None
        }
    });
    let _ = TOKENIZER.set(tok);
}

/// `tokenizer.json`, as transformers 5 (and so vLLM) loads it.
fn load(path: &str) -> tokenizers::Result<tokenizers::Tokenizer> {
    let mut json: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path)?)?;
    let config = std::fs::read_to_string(std::path::Path::new(path).with_file_name("tokenizer_config.json"))
        .ok()
        .and_then(|c| serde_json::from_str(&c).ok())
        .unwrap_or_default();
    as_llama_tokenizer(&mut json, &config);
    Ok(serde_json::from_value(json)?)
}

/// transformers 5's `LlamaTokenizer` keeps the vocabulary but rebuilds the
/// pipeline: no normalizer, a Metaspace pre-tokenizer, its own decoder. It
/// loads for `tokenizer_class: LlamaTokenizer[Fast]` unless the file is
/// byte-level (Llama 3 style). Older SentencePiece exports (TinyLlama, Llama
/// 2) prepend `▁` in the normalizer instead, which tokenizes text after a
/// special token differently and drops a single token's leading space.
fn as_llama_tokenizer(json: &mut serde_json::Value, config: &serde_json::Value) {
    use serde_json::json;
    let class = config["tokenizer_class"].as_str().unwrap_or("");
    if class.trim_end_matches("Fast") != "LlamaTokenizer" || json["pre_tokenizer"].to_string().contains("\"ByteLevel\"") {
        return;
    }
    let prefix_space = config["add_prefix_space"].as_bool().unwrap_or(true);
    let scheme = match (prefix_space, config["legacy"].as_bool().unwrap_or(false)) {
        (false, _) => "never",
        (true, true) => "always",
        (true, false) => "first",
    };
    json["normalizer"] = serde_json::Value::Null;
    json["pre_tokenizer"] = json!({"type": "Metaspace", "replacement": "▁", "prepend_scheme": scheme, "split": false});
    let mut decoders = vec![json!({"type": "Replace", "pattern": {"String": "▁"}, "content": " "}), json!({"type": "ByteFallback"}), json!({"type": "Fuse"})];
    if prefix_space {
        decoders.push(json!({"type": "Strip", "content": " ", "start": 1, "stop": 0}));
    }
    json["decoder"] = json!({"type": "Sequence", "decoders": decoders});
}

fn loaded() -> Option<&'static tokenizers::Tokenizer> {
    TOKENIZER.get().and_then(|o| o.as_ref())
}

/// True when a real tokenizer is active (introspection for logs/tests).
pub fn is_active() -> bool {
    loaded().is_some()
}

/// Split into token-ID blocks (up to `MAX_TOKEN_BLOCKS`, mirroring the
/// char path's window). Block width is `block_ids()` (vLLM's KV block
/// size) so routing-side chains align positionally with event-side chains.
/// `None` = no tokenizer loaded, caller falls back to chars.
pub fn token_blocks(prompt: &str) -> Option<Vec<Vec<u32>>> {
    let tok = loaded()?;
    let ids = tok.encode_fast(prompt, false).ok()?.get_ids().to_vec();
    if ids.is_empty() {
        return None;
    }
    let width = block_ids();
    let max = crate::chain::MAX_TOKEN_BLOCKS * width;
    Some(
        ids.into_iter()
            .take(max)
            .collect::<Vec<_>>()
            .chunks(width)
            .map(|c| c.to_vec())
            .collect(),
    )
}

/// Tokenizer-aware entry: token blocks when loaded, char fallback otherwise.
/// Router scoring and mock emission both go through here, so hashes stay
/// identical on both sides in either mode.
/// Routing works on checkpoints only (see `chain::checkpoint_depth`).
pub fn chain_hashes_routed(prompt: &str) -> Vec<String> {
    let dense = match token_blocks(prompt) {
        Some(blocks) => crate::chain::chain_hashes_tokens(&blocks),
        None => crate::chain::chain_hashes_chars(prompt),
    };
    crate::chain::checkpoints(dense)
}

/// The model's own chat template (`tokenizer_config.json` next to
/// `TOKENIZER_PATH`, or `CHAT_TEMPLATE_PATH`) with its bos/eos tokens.
struct ChatTemplate {
    env: minijinja::Environment<'static>,
    bos: String,
    eos: String,
}

static CHAT: OnceLock<Option<ChatTemplate>> = OnceLock::new();

fn chat_template() -> Option<&'static ChatTemplate> {
    CHAT.get_or_init(|| {
        let path = std::env::var("CHAT_TEMPLATE_PATH").ok().filter(|s| !s.is_empty()).or_else(|| {
            let tok = std::env::var("TOKENIZER_PATH").ok()?;
            Some(std::path::Path::new(&tok).with_file_name("tokenizer_config.json").to_str()?.to_string())
        })?;
        let cfg: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).ok()?).ok()?;
        // One template, or named ones (`default`, `tool_use`) as Mistral ships them.
        let sources: Vec<(String, String)> = match cfg.get("chat_template")? {
            serde_json::Value::String(s) => vec![("default".into(), s.clone())],
            serde_json::Value::Array(named) => named.iter().filter_map(|t| Some((t["name"].as_str()?.into(), t["template"].as_str()?.into()))).collect(),
            _ => return None,
        };
        let token = |k: &str| match cfg.get(k) {
            Some(serde_json::Value::String(s)) => s.clone(),
            Some(v) => v.get("content").and_then(|c| c.as_str()).unwrap_or("").to_string(),
            None => String::new(),
        };
        // Same settings as transformers' apply_chat_template.
        let mut env = minijinja::Environment::new();
        env.set_trim_blocks(true);
        env.set_lstrip_blocks(true);
        env.set_unknown_method_callback(minijinja_contrib::pycompat::unknown_method_callback);
        env.add_filter("tojson", py_tojson);
        env.add_function("strftime_now", strftime_now);
        env.add_function("raise_exception", |msg: String| -> Result<String, minijinja::Error> {
            Err(minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, msg))
        });
        for (name, source) in sources {
            if let Err(e) = env.add_template_owned(name, source) {
                tracing::warn!(path = %path, error = %e, "chat template does not compile, using engine /tokenize");
                return None;
            }
        }
        Some(ChatTemplate { env, bos: token("bos_token"), eos: token("eos_token") })
    })
    .as_ref()
}

/// transformers' `strftime_now`: `datetime.now().strftime(fmt)` in local
/// time, through C `strftime` as CPython does (Llama 3 dates its prompts).
fn strftime_now(fmt: String) -> String {
    #[repr(C, align(8))]
    struct Tm([u8; 128]); // opaque, larger than any libc `struct tm`
    extern "C" {
        fn time(t: *mut i64) -> i64;
        fn localtime_r(t: *const i64, tm: *mut Tm) -> *mut Tm;
        fn strftime(s: *mut u8, max: usize, fmt: *const std::ffi::c_char, tm: *const Tm) -> usize;
    }
    let Ok(fmt) = std::ffi::CString::new(fmt) else { return String::new() };
    let mut out = [0u8; 256];
    // SAFETY: valid pointers to owned buffers; strftime writes at most `out.len()` bytes.
    let n = unsafe {
        let now = time(std::ptr::null_mut());
        let mut tm = Tm([0; 128]);
        if localtime_r(&now, &mut tm).is_null() {
            return String::new();
        }
        strftime(out.as_mut_ptr(), out.len(), fmt.as_ptr(), &tm)
    };
    String::from_utf8_lossy(&out[..n]).into_owned()
}

/// Python `json.dumps` spacing (`", "`, `": "`), non-ASCII kept
/// (`ensure_ascii=False`).
struct PySpacing;
impl serde_json::ser::Formatter for PySpacing {
    fn begin_array_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_key<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
        w.write_all(b": ")
    }
}

/// transformers' `tojson`: Python `json.dumps` spacing (`", "`, `": "`),
/// no HTML escaping; `indent` gives json.dumps' pretty form.
fn py_tojson(value: minijinja::Value, kwargs: minijinja::value::Kwargs) -> Result<minijinja::Value, minijinja::Error> {
    let indent: Option<usize> = kwargs.get("indent")?;
    kwargs.assert_all_used()?;
    let err = |e: serde_json::Error| minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, e.to_string());
    let mut out = Vec::new();
    match indent {
        Some(n) => {
            let pad = vec![b' '; n];
            let mut ser = serde_json::Serializer::with_formatter(&mut out, serde_json::ser::PrettyFormatter::with_indent(&pad));
            serde::Serialize::serialize(&value, &mut ser).map_err(err)?;
        }
        None => serde::Serialize::serialize(&value, &mut serde_json::Serializer::with_formatter(&mut out, PySpacing)).map_err(err)?,
    }
    Ok(minijinja::Value::from_safe_string(String::from_utf8(out).expect("serde_json writes UTF-8")))
}

/// Prompt token IDs exactly as vLLM builds them, without a round trip:
/// a chat request rendered through the model's chat template, or a
/// completions prompt string. `body` is the `/tokenize` body
/// (`server::tokenize_body`). `None` = can't be sure (no tokenizer or
/// template, a per-request template, non-text content): ask the engine.
pub fn local_tokens(body: &serde_json::Value) -> Option<Vec<u32>> {
    let tok = loaded()?;
    if let Some(prompt) = body.get("prompt") {
        return Some(tok.encode_fast(prompt.as_str()?, true).ok()?.get_ids().to_vec());
    }
    if body.get("chat_template").is_some() {
        return None;
    }
    let chat = chat_template()?;
    let mut messages = body.get("messages")?.as_array()?.clone();
    for m in &mut messages {
        // vLLM joins text parts with newlines for string-content templates.
        if let Some(parts) = m.get("content").and_then(|c| c.as_array()) {
            let texts: Option<Vec<&str>> = parts
                .iter()
                .map(|p| (p.get("type")?.as_str()? == "text").then(|| p.get("text")?.as_str()).flatten())
                .collect();
            m["content"] = texts?.join("\n").into();
        }
        // vLLM hands templates tool-call arguments as objects, not JSON text.
        for call in m.get_mut("tool_calls").and_then(|c| c.as_array_mut()).into_iter().flatten() {
            if let Some(args) = call.pointer_mut("/function/arguments") {
                if let Some(parsed) = args.as_str().and_then(|a| serde_json::from_str(a).ok()) {
                    *args = parsed;
                }
            }
        }
    }
    let mut ctx = serde_json::json!({
        "messages": messages,
        "add_generation_prompt": body.get("add_generation_prompt").and_then(|v| v.as_bool()).unwrap_or(true),
        "bos_token": chat.bos,
        "eos_token": chat.eos,
    });
    for k in ["tools", "continue_final_message"] {
        if let Some(v) = body.get(k) {
            ctx[k] = v.clone();
        }
    }
    if let Some(kwargs) = body.get("chat_template_kwargs").and_then(|v| v.as_object()) {
        for (k, v) in kwargs {
            ctx[k.as_str()] = v.clone();
        }
    }
    if body.get("continue_final_message").and_then(|v| v.as_bool()) == Some(true) {
        return None; // vLLM trims the rendered tail; not mirrored here.
    }
    // transformers' choice among named templates: `tool_use` when tools are given.
    let tools = body.get("tools").is_some_and(|t| !t.is_null()) && chat.env.get_template("tool_use").is_ok();
    let text = chat.env.get_template(if tools { "tool_use" } else { "default" }).ok()?.render(minijinja::Value::from_serialize(&ctx)).ok()?;
    Some(tok.encode_fast(text.as_str(), false).ok()?.get_ids().to_vec())
}

#[cfg(test)]
mod chat_parity {
    /// Live parity with a vLLM engine: `TOKENIZER_PATH=<model>/tokenizer.json
    /// TOKENIZE_CHECK_URL=http://localhost:8101 cargo test chat_parity -- --ignored`
    #[tokio::test]
    #[ignore]
    async fn local_tokens_match_engine_tokenize() {
        super::init_from_env();
        let url = std::env::var("TOKENIZE_CHECK_URL").expect("TOKENIZE_CHECK_URL");
        let model = std::env::var("TOKENIZE_CHECK_MODEL").unwrap_or("Qwen/Qwen3-0.6B".into());
        let tool = serde_json::json!([{"type": "function", "function": {"name": "get_weather", "description": "Weather", "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}}]);
        let cases = vec![
            serde_json::json!({"messages": [{"role": "user", "content": "Hello there"}]}),
            serde_json::json!({"messages": [{"role": "system", "content": "You are terse."}, {"role": "user", "content": "Explain KV caches\nin two lines."}]}),
            serde_json::json!({"messages": [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "<think>\nuser greets\n</think>\n\nHello!"}, {"role": "user", "content": "and now?"}]}),
            serde_json::json!({"messages": [{"role": "user", "content": [{"type": "text", "text": "part one"}, {"type": "text", "text": "part two"}]}]}),
            serde_json::json!({"messages": [{"role": "user", "content": "no thinking"}], "chat_template_kwargs": {"enable_thinking": false}}),
            serde_json::json!({"messages": [{"role": "user", "content": "weather in Hanoi?"}], "tools": tool}),
            serde_json::json!({"messages": [{"role": "user", "content": "weather in Hanoi?"}, {"role": "assistant", "content": "", "tool_calls": [{"id": "call_1", "type": "function", "function": {"name": "get_weather", "arguments": "{\"city\": \"Hanoi\"}"}}]}, {"role": "tool", "content": "31C sunny"}], "tools": tool}),
            serde_json::json!({"messages": [{"role": "user", "content": "Xin chào 👋 — ünïcödé  double  spaces\t tabs"}]}),
            serde_json::json!({"messages": [{"role": "user", "content": "no gen prompt"}], "add_generation_prompt": false}),
            serde_json::json!({"messages": [{"role": "user", "content": "Write 'café ñandú 日本語 🎉' back exactly. /no_think"}]}),
            serde_json::json!({"prompt": "Once upon a time"}),
        ];
        let client = reqwest::Client::new();
        let mut bad = vec![];
        for (i, mut body) in cases.into_iter().enumerate() {
            body["model"] = model.clone().into();
            if body.get("messages").is_some() && body.get("add_generation_prompt").is_none() {
                body["add_generation_prompt"] = true.into();
            }
            let engine: serde_json::Value = client.post(format!("{url}/tokenize")).json(&body).send().await.unwrap().json().await.unwrap();
            let want: Vec<u32> = engine["tokens"].as_array().unwrap_or_else(|| panic!("case {i}: {engine}")).iter().map(|t| t.as_u64().unwrap() as u32).collect();
            let got = super::local_tokens(&body);
            if got.as_deref() != Some(&want[..]) {
                bad.push((i, got.map(|g| g.len()), want.len()));
            }
        }
        assert!(bad.is_empty(), "mismatched cases (index, local len, engine len): {bad:?}");
        // Cost of the local path for a ~5.5k-token chat (the engine round
        // trip it replaces: 3.7 ms idle, 38 ms at 16 in flight on Metal).
        let long = serde_json::json!({"model": model, "add_generation_prompt": true,
            "messages": [{"role": "user", "content": (0..400).map(|k| format!("w1x{k}")).collect::<Vec<_>>().join(" ")}]});
        let t = std::time::Instant::now();
        for _ in 0..50 {
            super::local_tokens(&long).unwrap();
        }
        eprintln!("local_tokens: {:.2} ms per 5.5k-token chat", t.elapsed().as_secs_f64() * 1000.0 / 50.0);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    #[test]
    fn strftime_now_formats_local_time() {
        let year = super::strftime_now("%Y".into()).parse::<i32>().unwrap();
        assert!(year >= 2026);
        assert_eq!(super::strftime_now("%d %b %Y".into()).len(), 11);
        assert_eq!(super::strftime_now("100%%".into()), "100%");
    }

    #[test]
    fn llama_tokenizers_load_as_transformers_rebuilds_them() {
        let legacy_export = || json!({"normalizer": {"type": "Sequence"}, "pre_tokenizer": null, "decoder": null});
        let mut tok = legacy_export();
        super::as_llama_tokenizer(&mut tok, &json!({"tokenizer_class": "LlamaTokenizerFast"}));
        assert_eq!(tok["normalizer"], Value::Null);
        assert_eq!(tok["pre_tokenizer"]["prepend_scheme"], "first");
        assert_eq!(tok["decoder"]["decoders"].as_array().unwrap().len(), 4);
        let mut legacy = legacy_export();
        super::as_llama_tokenizer(&mut legacy, &json!({"tokenizer_class": "LlamaTokenizer", "legacy": true}));
        assert_eq!(legacy["pre_tokenizer"]["prepend_scheme"], "always");
        // Byte-level files and other classes load as written.
        let mut byte_level = json!({"pre_tokenizer": {"type": "ByteLevel"}});
        super::as_llama_tokenizer(&mut byte_level, &json!({"tokenizer_class": "LlamaTokenizer"}));
        assert_eq!(byte_level["pre_tokenizer"]["type"], "ByteLevel");
        let mut other = legacy_export();
        super::as_llama_tokenizer(&mut other, &json!({"tokenizer_class": "Qwen2Tokenizer"}));
        assert_eq!(other, legacy_export());
    }
}
