//! Model aliases: resolve once at the HTTP edge, then route on the target.
//!
//! Targets and weights come only from config, bounding metric cardinality.
//! Non-alias requests keep their original bytes; only a resolved alias pays
//! for JSON re-serialization.

use axum::body::Bytes;
use rand::Rng;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone, PartialEq, Eq)]
struct AliasTarget {
    name: String,
    weight: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Alias {
    targets: Vec<AliasTarget>,
    total_weight: u64,
}

/// Validated alias table. One lookup only: targets are concrete model ids,
/// not other aliases, so a config cycle cannot stall the request path.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelAliases {
    entries: HashMap<String, Alias>,
}

impl ModelAliases {
    /// Alias names clients may request (advertised by `GET /v1/models`).
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(String::as_str)
    }

    /// Parse `alias=target[:weight]|...;...`; omitted weights default to 1.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut out = Self::default();
        if raw.trim().is_empty() {
            return Ok(out);
        }
        for entry in raw.split(';') {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err("empty alias entry".into());
            }
            let (alias, spec) = entry
                .split_once('=')
                .ok_or_else(|| format!("alias entry {entry:?} is missing '='"))?;
            let alias = alias.trim();
            if alias.is_empty() {
                return Err("alias name is empty".into());
            }
            if out.entries.contains_key(alias) {
                return Err(format!("duplicate alias {alias:?}"));
            }
            out.entries.insert(alias.to_string(), parse_targets(alias, spec)?);
        }
        Ok(out)
    }

    fn from_yaml(raw: BTreeMap<String, String>) -> Result<Self, String> {
        let mut out = Self::default();
        for (alias, spec) in raw {
            let alias = alias.trim();
            if alias.is_empty() {
                return Err("alias name is empty".into());
            }
            if out.entries.contains_key(alias) {
                return Err(format!("duplicate alias {alias:?}"));
            }
            out.entries.insert(alias.to_string(), parse_targets(alias, &spec)?);
        }
        Ok(out)
    }

    /// Weighted-random normally; a session id replaces RNG with a stable hash
    /// ticket so canary assignment survives retries and backend re-selection.
    pub fn resolve(&self, requested: &str, session: Option<&str>) -> Option<&str> {
        let alias = self.entries.get(requested)?;
        let ticket = match session {
            Some(id) => session_ticket(id, alias.total_weight),
            None => rand::thread_rng().gen_range(0..alias.total_weight),
        };
        Some(pick_from_u64(alias, ticket).name.as_str())
    }
}

impl<'de> Deserialize<'de> for ModelAliases {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = BTreeMap::<String, String>::deserialize(deserializer)?;
        Self::from_yaml(raw).map_err(serde::de::Error::custom)
    }
}

impl Serialize for ModelAliases {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Serialization is config/debug only, never the request hot path.
        let raw: BTreeMap<_, _> = self
            .entries
            .iter()
            .map(|(alias, a)| {
                let spec = a
                    .targets
                    .iter()
                    .map(|t| format!("{}:{}", t.name, t.weight))
                    .collect::<Vec<_>>()
                    .join("|");
                (alias.clone(), spec)
            })
            .collect();
        raw.serialize(serializer)
    }
}

fn parse_targets(alias: &str, spec: &str) -> Result<Alias, String> {
    if spec.trim().is_empty() {
        return Err(format!("alias {alias:?} has no targets"));
    }
    let mut targets = Vec::new();
    let mut total_weight = 0u64;
    for item in spec.split('|') {
        let item = item.trim();
        if item.is_empty() {
            return Err(format!("alias {alias:?} has an empty target"));
        }
        let (name, weight) = match item.rsplit_once(':') {
            Some((name, weight)) => {
                let weight = weight.trim().parse::<u64>().map_err(|_| {
                    format!("alias {alias:?} target {item:?} has an invalid weight")
                })?;
                (name.trim(), weight)
            }
            None => (item, 1),
        };
        if name.is_empty() {
            return Err(format!("alias {alias:?} has an empty target"));
        }
        if weight == 0 {
            return Err(format!("alias {alias:?} target {name:?} has zero weight"));
        }
        total_weight = total_weight.checked_add(weight).ok_or_else(|| {
            format!("alias {alias:?} total weight overflows u64")
        })?;
        targets.push(AliasTarget { name: name.to_string(), weight });
    }
    Ok(Alias { targets, total_weight })
}

/// `ticket` is already reduced into `0..total_weight`; keeping this pure makes
/// weight boundaries and the full distribution testable without flaky RNG.
fn pick_from_u64(alias: &Alias, ticket: u64) -> &AliasTarget {
    debug_assert!(ticket < alias.total_weight);
    let mut ticket = ticket;
    for target in &alias.targets {
        if ticket < target.weight {
            return target;
        }
        ticket -= target.weight;
    }
    unreachable!("validated weights cover every in-range ticket")
}

fn session_ticket(session: &str, total_weight: u64) -> u64 {
    let hash = blake3::hash(session.as_bytes());
    let mut head = [0u8; 8];
    head.copy_from_slice(&hash.as_bytes()[..8]);
    u64::from_le_bytes(head) % total_weight
}

/// Rewrite only the top-level model after an alias has resolved. Failure
/// returns None so the caller can retain the original model and raw bytes.
pub fn rewrite_model(raw: &[u8], target: &str) -> Option<Bytes> {
    let mut body: Value = serde_json::from_slice(raw).ok()?;
    body.as_object_mut()?
        .insert("model".into(), Value::String(target.to_string()));
    serde_json::to_vec(&body).ok().map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parser_accepts_weights_and_default_weight() {
        let aliases = ModelAliases::parse("chat=llama-8b:90|llama-8b-v2:10;code=qwen-coder")
            .unwrap();
        let chat = &aliases.entries["chat"];
        assert_eq!(chat.total_weight, 100);
        assert_eq!(chat.targets[0].name, "llama-8b");
        assert_eq!(chat.targets[0].weight, 90);
        assert_eq!(chat.targets[1].weight, 10);
        let code = &aliases.entries["code"];
        assert_eq!(code.total_weight, 1);
        assert_eq!(code.targets[0].name, "qwen-coder");

        let yaml: ModelAliases = serde_yaml::from_str(
            "chat: llama-8b:90|llama-8b-v2:10\ncode: qwen-coder\n",
        )
        .unwrap();
        assert_eq!(yaml, aliases);
    }

    #[test]
    fn parser_rejects_malformed_input() {
        for raw in [
            "chat",
            "=llama",
            "chat=",
            "chat=|llama",
            "chat=llama|",
            "chat=llama:0",
            "chat=llama:nope",
            "chat=llama;;code=qwen",
            "chat=llama;chat=qwen",
        ] {
            assert!(ModelAliases::parse(raw).is_err(), "accepted {raw:?}");
        }
        assert!(ModelAliases::parse("chat=18446744073709551615:18446744073709551615|x:1")
            .is_err());
    }

    #[test]
    fn weighted_pick_covers_the_whole_range() {
        let aliases = ModelAliases::parse("chat=old:90|new:10").unwrap();
        let alias = &aliases.entries["chat"];
        let mut counts = [0; 2];
        for ticket in 0..alias.total_weight {
            let index = if pick_from_u64(alias, ticket).name == "old" { 0 } else { 1 };
            counts[index] += 1;
        }
        assert_eq!(counts, [90, 10]);
        assert_eq!(pick_from_u64(alias, 89).name, "old");
        assert_eq!(pick_from_u64(alias, 90).name, "new");
    }

    #[test]
    fn session_hashing_is_stable() {
        let aliases = ModelAliases::parse("chat=old:90|new:10").unwrap();
        let selected = aliases.resolve("chat", Some("canary-session")).unwrap();
        for _ in 0..100 {
            assert_eq!(aliases.resolve("chat", Some("canary-session")), Some(selected));
        }
        let ticket = session_ticket("canary-session", 100);
        assert_eq!(selected, pick_from_u64(&aliases.entries["chat"], ticket).name);
    }

    #[test]
    fn body_rewrite_changes_only_top_level_model() {
        let raw = br#"{"model":"chat","stream":false,"messages":[{"role":"user","content":"model stays text"}],"nested":{"model":"untouched"},"n":42}"#;
        let rewritten = rewrite_model(raw, "chat-v2").unwrap();
        let before: Value = serde_json::from_slice(raw).unwrap();
        let mut after: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(after["model"], json!("chat-v2"));
        assert_eq!(after["nested"]["model"], json!("untouched"));
        assert_eq!(after["stream"], json!(false));
        assert_eq!(after["n"], json!(42));
        after.as_object_mut().unwrap().insert("model".into(), json!("chat"));
        assert_eq!(after, before);
    }

    #[test]
    fn rewrite_rejects_non_objects() {
        assert!(rewrite_model(br#"["chat"]"#, "target").is_none());
        assert!(rewrite_model(b"{", "target").is_none());
    }
}
