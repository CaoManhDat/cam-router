//! ZMQ gateway: vLLM native KV events → [`crate::kv_events`].
//!
//! Real wire (from vLLM source `vllm/distributed/kv_events.py`):
//! PUB multipart `(topic_bytes, seq_be64, msgspec-msgpack(EventBatch))`,
//! default endpoint `tcp://*:5557`, empty topic. `EventBatch` is array-like
//! `[ts, events, data_parallel_rank?]`; events are tagged
//! `BlockStored | BlockRemoved | AllBlocksCleared` maps. `ExternalBlockHash`
//! is `bytes | int` — stringified opaquely here (hex/decimal) until the
//! Ryzen vLLM-CPU run verifies hash parity with the router's chain keys.
//!
//! Fail-open everywhere: undecodable frames are skipped, disconnects
//! reconnect with backoff, unknown backends are no-ops downstream.
//! Disabled unless `ZMQ_KV_ENDPOINT` or `ZMQ_KV_BIND` is set.
use std::collections::{HashMap, HashSet};


#[derive(Debug, Clone)]
pub struct ZmqConfig {
    pub endpoint: String,
    pub topic: String,
    pub backend_id: String,
    /// The engine's replay socket (vLLM `replay_endpoint`): on connect, its
    /// buffered batches seed the index before live events apply.
    pub replay: Option<String>,
}

impl ZmqConfig {
    pub fn from_env() -> Option<Self> {
        let endpoint = std::env::var("ZMQ_KV_ENDPOINT").ok().filter(|s| !s.is_empty())?;
        Some(Self {
            endpoint,
            topic: std::env::var("ZMQ_KV_TOPIC").unwrap_or_default(),
            backend_id: std::env::var("ZMQ_BACKEND_ID").unwrap_or_else(|_| "vllm-0".into()),
            replay: std::env::var("ZMQ_KV_REPLAY_ENDPOINT").ok().filter(|s| !s.is_empty()),
        })
    }

    pub fn bind_from_env() -> Option<String> {
        let bind = std::env::var("ZMQ_KV_BIND").ok().filter(|s| !s.is_empty());
        if bind.is_some()
            && std::env::var("ZMQ_KV_ENDPOINT").ok().filter(|s| !s.is_empty()).is_some()
        {
            tracing::warn!("both ZMQ_KV_BIND and ZMQ_KV_ENDPOINT set; using bind mode");
        }
        bind
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WireOp {
    Stored { hashes: Vec<String>, parent: Option<String>, token_ids: Vec<u32>, block_size: usize, lora: Option<String>, salt: Option<String> },
    Removed { hashes: Vec<String> },
    Cleared,
}

fn wire_key(v: &rmpv::Value) -> Option<String> {
    use rmpv::Value as V;
    match v {
        V::String(s) => s.as_str().map(|x| x.to_owned()),
        // uint64 hashes >= 2^63 don't fit i64: try u64 first.
        V::Integer(i) => i.as_u64().map(|x| x.to_string()).or_else(|| i.as_i64().map(|x| x.to_string())),
        V::Binary(b) => Some(hex_of(b)),
        _ => None,
    }
}

fn hex_of(b: &[u8]) -> String {
    const H: &[u8] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

fn str_field(map: &[(rmpv::Value, rmpv::Value)], key: &str) -> Option<String> {
    use rmpv::Value as V;
    map.iter().find_map(|(k, v)| match k {
        V::String(s) if s.as_str() == Some(key) => match v {
            V::String(x) => x.as_str().map(|x| x.to_owned()),
            _ => None,
        },
        _ => None,
    })
}

fn hashes_field(map: &[(rmpv::Value, rmpv::Value)]) -> Vec<String> {
    use rmpv::Value as V;
    let arr = map.iter().find_map(|(k, v)| match k {
        V::String(s) if s.as_str() == Some("block_hashes") => Some(v),
        _ => None,
    });
    match arr {
        Some(V::Array(items)) => items.iter().filter_map(wire_key).collect(),
        _ => Vec::new(),
    }
}

/// `parent_block_hash`: nil (chain root) or a hash in any `wire_key` form.
fn field<'a>(map: &'a [(rmpv::Value, rmpv::Value)], key: &str) -> Option<&'a rmpv::Value> {
    map.iter().find_map(|(k, v)| match k {
        rmpv::Value::String(s) if s.as_str() == Some(key) => Some(v),
        _ => None,
    })
}

/// The `cache_salt` of a root block: vLLM puts it, untagged, among the first
/// block's `extra_keys` after the LoRA name. The chain is keyed under it
/// (`chain::scope_root`), and children inherit it through their parent.
fn root_salt(parent: &Option<String>, lora_name: Option<&rmpv::Value>, extra_keys: Option<&rmpv::Value>) -> Option<String> {
    use rmpv::Value as V;
    let Some(V::Array(blocks)) = extra_keys else { return None };
    let Some(V::Array(first)) = blocks.first() else { return None };
    if parent.is_some() {
        return None;
    }
    first.iter().find(|&k| matches!(k, V::String(_)) && Some(k) != lora_name).and_then(|k| k.as_str()).map(str::to_owned)
}

fn parent_field(map: &[(rmpv::Value, rmpv::Value)]) -> Option<String> {
    map.iter().find_map(|(k, v)| match k {
        rmpv::Value::String(s) if s.as_str() == Some("parent_block_hash") => wire_key(v),
        _ => None,
    })
}

/// `token_ids` flat array (u32 IDs, one per cached token, block-major).
/// Non-integer entries are skipped (fail-open); missing field = empty
/// (legacy/mock path confirms hashes as-is).
fn token_ids_field(map: &[(rmpv::Value, rmpv::Value)]) -> Vec<u32> {
    use rmpv::Value as V;
    let arr = map.iter().find_map(|(k, v)| match k {
        V::String(s) if s.as_str() == Some("token_ids") => Some(v),
        _ => None,
    });
    match arr {
        Some(V::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                V::Integer(i) => i.as_u64().and_then(|n| u32::try_from(n).ok()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// `block_size` (tokens per hashed block). 0 = absent (legacy path).
fn block_size_field(map: &[(rmpv::Value, rmpv::Value)]) -> usize {
    use rmpv::Value as V;
    map.iter()
        .find_map(|(k, v)| match (k, v) {
            (V::String(s), V::Integer(i)) if s.as_str() == Some("block_size") => {
                i.as_u64().and_then(|n| usize::try_from(n).ok())
            }
            _ => None,
        })
        .unwrap_or(0)
}

/// Decode one PUB payload (frame 3) into wire ops. Outer `EventBatch` is
/// array-like `[ts, events, ...]`; inner events are tagged maps.
pub fn decode_batch(payload: &[u8]) -> Result<Vec<WireOp>, String> {
    let mut rd: &[u8] = payload;
    let val = rmpv::decode::read_value(&mut rd).map_err(|e| e.to_string())?;
    let events = match &val {
        rmpv::Value::Array(arr) => arr.get(1).cloned().unwrap_or(rmpv::Value::Nil),
        _ => return Ok(Vec::new()),
    };
    let items = match events {
        rmpv::Value::Array(v) => v,
        _ => return Ok(Vec::new()),
    };
    let mut out = Vec::new();
    for ev in items {
        let map = match ev {
            rmpv::Value::Map(m) => m,
            rmpv::Value::Array(a) => {
                if let Some(op) = decode_positional(&a) {
                    out.push(op);
                }
                continue;
            }
            _ => continue,
        };
        let t = str_field(&map, "type").or_else(|| str_field(&map, "__type__")).unwrap_or_default();
        if t.contains("BlockStored") {
            let parent = parent_field(&map);
            let salt = root_salt(&parent, field(&map, "lora_name"), field(&map, "extra_keys"));
            out.push(WireOp::Stored {
                hashes: hashes_field(&map),
                parent,
                token_ids: token_ids_field(&map),
                block_size: block_size_field(&map),
                lora: str_field(&map, "lora_name"),
                salt,
            });
        } else if t.contains("BlockRemoved") {
            out.push(WireOp::Removed { hashes: hashes_field(&map) });
        } else if t.contains("AllBlocksCleared") || t.contains("Cleared") {
            out.push(WireOp::Cleared);
        }
    }
    Ok(out)
}

/// msgspec `array_like=True, tag=True` events (vLLM's long-standing default
/// and llm-d-inference-sim's default): `[tag, field0, field1, ...]`.
/// BlockStored = [tag, block_hashes, parent_block_hash, token_ids,
/// block_size, ...]; BlockRemoved = [tag, block_hashes, ...];
/// AllBlocksCleared = [tag].
fn decode_positional(a: &[rmpv::Value]) -> Option<WireOp> {
    use rmpv::Value as V;
    let tag = match a.first()? {
        V::String(s) => s.as_str()?.to_owned(),
        _ => return None,
    };
    let hashes = |i: usize| match a.get(i) {
        Some(V::Array(items)) => items.iter().filter_map(wire_key).collect(),
        _ => Vec::new(),
    };
    if tag.contains("BlockStored") {
        let token_ids = match a.get(3) {
            Some(V::Array(items)) => items
                .iter()
                .filter_map(|v| match v {
                    V::Integer(i) => i.as_u64().and_then(|n| u32::try_from(n).ok()),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        let block_size = match a.get(4) {
            Some(V::Integer(i)) => i.as_u64().and_then(|n| usize::try_from(n).ok()).unwrap_or(0),
            _ => 0,
        };
        let parent = a.get(2).and_then(wire_key);
        // Positional tail: [5] lora_id, [6] medium, [7] lora_name, [8] extra_keys.
        let salt = root_salt(&parent, a.get(7), a.get(8));
        let lora = match a.get(7) {
            Some(V::String(s)) => s.as_str().map(str::to_owned),
            _ => None,
        };
        Some(WireOp::Stored { hashes: hashes(1), parent, token_ids, block_size, lora, salt })
    } else if tag.contains("BlockRemoved") {
        Some(WireOp::Removed { hashes: hashes(1) })
    } else if tag.contains("Cleared") {
        Some(WireOp::Cleared)
    } else {
        None
    }
}

pub fn to_kv_event(op: &WireOp, backend_id: &str) -> Option<crate::kv_events::KvEvent> {
    use crate::kv_events::KvEvent as K;
    match op {
        WireOp::Stored { hashes, parent, token_ids, block_size, lora, salt } if !hashes.is_empty() => Some(K::Stored {
            backend_id: backend_id.to_string(),
            hashes: hashes.clone(),
            index: 0,
            token_ids: token_ids.clone(),
            block_size: *block_size,
            parent: parent.clone(),
            lora: lora.clone(),
            salt: salt.clone(),
        }),
        WireOp::Removed { hashes } if !hashes.is_empty() => Some(K::Removed {
            backend_id: backend_id.to_string(),
            hashes: hashes.clone(),
        }),
        WireOp::Cleared => Some(K::Cleared { backend_id: backend_id.to_string() }),
        _ => None,
    }
}

/// Long-lived subscriber. Connects, subscribes, applies batches.
/// Never returns except on fatal config error; reconnects on failure.
pub async fn run_loop(cfg: ZmqConfig) {
    use zeromq::{Socket, SocketRecv, SubSocket};
    // Kept across reconnects: an engine that restarted meanwhile shows up
    // as a lower sequence number.
    let mut last_seq = None;
    loop {
        let mut sub = SubSocket::new();
        if let Err(e) = sub.connect(&cfg.endpoint).await {
            tracing::warn!(endpoint = %cfg.endpoint, error = %e, "zmq gateway connect failed, retrying");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        if let Err(e) = sub.subscribe(&cfg.topic).await {
            tracing::warn!(error = %e, "zmq gateway subscribe failed, retrying");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        tracing::info!(endpoint = %cfg.endpoint, backend = %cfg.backend_id, "zmq gateway live");
        // Subscribed first, so live batches queue while the replay runs;
        // those the replay already covered are skipped below.
        let mut replayed = match &cfg.replay {
            Some(replay) => seed_from_replay(replay, &cfg.backend_id, &mut last_seq).await,
            None => None,
        };
        loop {
            let msg = match sub.recv().await {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(error = %e, "zmq gateway recv failed, reconnecting");
                    break;
                }
            };
            // Multipart (topic, seq, payload); single-frame also tolerated.
            let frames: Vec<Vec<u8>> = msg.into_vec().into_iter().map(|f| f.to_vec()).collect();
            if let (Some((lo, hi)), Some(seq)) = (replayed, frames.get(1).and_then(|f| seq_of(f))) {
                if (lo..=hi).contains(&seq) {
                    continue;
                }
                replayed = None;
            }
            apply_frames(&cfg.backend_id, &mut last_seq, &frames);
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// Apply one (topic, seq, payload) message; a single frame is the payload.
fn apply_frames(backend_id: &str, last_seq: &mut Option<u64>, frames: &[Vec<u8>]) {
    let payload = if frames.len() >= 3 { &frames[2] } else if let Some(f) = frames.last() { f } else { return };
    if frames.len() >= 3 && restarted(last_seq, &frames[1]) {
        clear_restarted(backend_id);
    }
    let Ok(ops) = decode_batch(payload) else { return };
    for op in &ops {
        if let Some(ev) = to_kv_event(op, backend_id) {
            let n = crate::kv_events::apply_to_registered(&ev);
            tracing::debug!(touched = n, op = ?op, "zmq gateway applied");
        }
    }
}

fn seq_of(frame: &[u8]) -> Option<u64> {
    <[u8; 8]>::try_from(frame).ok().map(u64::from_be_bytes)
}

/// Ask the engine's replay socket for the batches it still buffers (vLLM
/// keeps the last `buffer_steps`, 10k by default) past the last one seen,
/// and apply them in order.
/// Returns the replayed sequence range. Gives up after 10 s: live events
/// still apply, the index just starts colder.
async fn seed_from_replay(endpoint: &str, backend_id: &str, last_seq: &mut Option<u64>) -> Option<(u64, u64)> {
    use zeromq::{DealerSocket, Socket, SocketRecv, SocketSend, ZmqMessage};
    let mut range: Option<(u64, u64)> = None;
    let run = async {
        let mut dealer = DealerSocket::new();
        dealer.connect(endpoint).await.map_err(|e| e.to_string())?;
        // From the start on first connect; after a reconnect, only the gap.
        let from = last_seq.map_or(0, |l| l + 1);
        let ask = vec![bytes::Bytes::new(), bytes::Bytes::from(from.to_be_bytes().to_vec())];
        dealer.send(ZmqMessage::try_from(ask).map_err(|e| e.to_string())?).await.map_err(|e| e.to_string())?;
        loop {
            // (empty, topic, seq, payload); seq -1 ends the replay.
            let frames: Vec<Vec<u8>> = dealer.recv().await.map_err(|e| e.to_string())?.into_vec().into_iter().map(|f| f.to_vec()).collect();
            let Some(seq) = frames.get(2).and_then(|f| seq_of(f)) else { continue };
            if seq == u64::MAX {
                return Ok::<_, String>(());
            }
            apply_frames(backend_id, last_seq, &frames[1..]);
            range = Some((range.map_or(seq, |r| r.0.min(seq)), range.map_or(seq, |r| r.1.max(seq))));
        }
    };
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), run).await;
    match outcome {
        Ok(Ok(())) => tracing::info!(backend = %backend_id, range = ?range, "kv events: seeded from the engine's replay buffer"),
        Ok(Err(e)) => tracing::warn!(backend = %backend_id, error = %e, "kv events: replay failed, starting from live events"),
        Err(_) => tracing::warn!(backend = %backend_id, range = ?range, "kv events: replay timed out, starting from live events"),
    }
    range
}

/// vLLM numbers a publisher's batches from 0, so a sequence number at or
/// below the last one seen means the engine restarted with an empty cache.
fn restarted(last: &mut Option<u64>, seq_frame: &[u8]) -> bool {
    let Ok(bytes) = <[u8; 8]>::try_from(seq_frame) else { return false };
    let seq = u64::from_be_bytes(bytes);
    let restarted = last.is_some_and(|l| seq <= l);
    *last = Some(seq);
    restarted
}

/// Forget everything the index credits to a restarted engine.
fn clear_restarted(backend_id: &str) {
    let n = crate::kv_events::apply_to_registered(&crate::kv_events::KvEvent::Cleared { backend_id: backend_id.to_string() });
    tracing::info!(backend = %backend_id, cleared = n, "kv events: engine restarted, cleared its prefix entries");
}

/// The engines' event port when every router pulls from every engine
/// (`ZMQ_KV_PORT`).
pub fn pull_port() -> Option<u16> {
    std::env::var("ZMQ_KV_PORT").ok().and_then(|p| p.parse().ok())
}

/// The engines' replay port in pull mode (`ZMQ_KV_REPLAY_PORT`, vLLM
/// `replay_endpoint`).
fn replay_port() -> Option<u16> {
    std::env::var("ZMQ_KV_REPLAY_PORT").ok().and_then(|p| p.parse().ok())
}

/// Per-engine pull (`ZMQ_KV_PORT`): every router subscribes to every
/// backend's own publisher (`tcp://<backend host>:<port>`, vLLM's default
/// `tcp://*:5557`), so each replica sees every engine's events first-hand.
/// Cost is routers x engines sockets, and each event goes to every router.
/// Re-checks the registry every 2 s: new backends get a subscriber, removed
/// ones lose theirs.
pub async fn run_pull_loop(port: u16, registry: crate::state::SharedRegistry) {
    let mut subs = HashMap::new();
    loop {
        // vLLM offsets both ports by the data-parallel rank.
        let rank_of = |id: &str| registry.get_by_id(id).and_then(|b| b.dp_rank.get().copied()).unwrap_or(0) as u16;
        let wanted = registry
            .snapshot()
            .into_iter()
            .filter_map(|b| Some((b.id.clone(), pull_endpoint(&b.url, port + rank_of(&b.id))?)))
            .collect();
        let start = |id: &str, endpoint: &str| {
            let replay = replay_port().and_then(|p| Some(format!("{}:{}", endpoint.rsplit_once(':')?.0, p + rank_of(id))));
            tokio::spawn(run_loop(ZmqConfig { endpoint: endpoint.into(), topic: String::new(), backend_id: id.into(), replay }))
        };
        for id in sync_subs(&mut subs, wanted, |task| task.abort(), start) {
            clear_restarted(&id);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Stop subscriptions no longer wanted and start new ones. Keyed by
/// (backend, endpoint), so a pod back under the same name with a new IP is
/// re-subscribed. Returns those backends: a new engine, with an empty cache.
fn sync_subs<H>(
    subs: &mut HashMap<(String, String), H>,
    wanted: HashSet<(String, String)>,
    mut stop: impl FnMut(H),
    mut start: impl FnMut(&str, &str) -> H,
) -> Vec<String> {
    let gone: Vec<_> = subs.keys().filter(|k| !wanted.contains(*k)).cloned().collect();
    let mut moved = Vec::new();
    for key in gone {
        stop(subs.remove(&key).expect("listed above"));
        if wanted.iter().any(|(id, _)| *id == key.0) {
            moved.push(key.0);
        }
    }
    for (id, endpoint) in wanted {
        subs.entry((id, endpoint)).or_insert_with_key(|(id, endpoint)| start(id, endpoint));
    }
    moved
}

/// `http://10.0.0.7:8000` -> `tcp://10.0.0.7:<port>`.
fn pull_endpoint(url: &str, port: u16) -> Option<String> {
    // host_str keeps IPv6 brackets.
    Some(format!("tcp://{}:{port}", reqwest::Url::parse(url).ok()?.host_str()?))
}

/// Parse llm-d's `kv@<pod-ip>[:<port>]@<model>` topic.
fn parse_topic(topic: &str) -> Option<(std::net::IpAddr, Option<u16>)> {
    let mut parts = topic.split('@');
    if parts.next() != Some("kv") {
        return None;
    }
    let endpoint = parts.next()?;
    let model = parts.next()?;
    if model.is_empty() || parts.next().is_some() {
        return None;
    }
    if let Ok(ip) = endpoint.parse() {
        return Some((ip, None));
    }
    let (ip, port) = endpoint.rsplit_once(':')?;
    Some((ip.parse().ok()?, Some(port.parse::<u16>().ok()?)))
}

/// Resolve against the current registry on every batch; Pod membership can
/// change between any two events. No DNS: llm-d's topic carries a Pod IP.
/// A non-IP endpoint names the backend directly (`kv@sim-0@model` -> backend
/// id `sim-0`): engines outside the cluster behind a forwarding Pod know
/// that Pod's name before it exists, but not its IP.
fn backend_for_topic(registry: &crate::state::Registry, topic: &str) -> Option<String> {
    let Some((ip, port)) = parse_topic(topic) else {
        let mut parts = topic.split('@');
        let (Some("kv"), Some(name), Some(model), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        if name.is_empty() || model.is_empty() {
            return None;
        }
        return registry
            .snapshot()
            .into_iter()
            .find(|b| b.id == name)
            .map(|b| b.id.clone());
    };
    registry.snapshot().into_iter().find_map(|backend| {
        let url = reqwest::Url::parse(&backend.url).ok()?;
        if url.host_str()?.parse::<std::net::IpAddr>().ok()? != ip {
            return None;
        }
        if port.is_some() && url.port_or_known_default() != port {
            return None;
        }
        Some(backend.id.clone())
    })
}

/// Fleet subscriber: bind once and let every engine's PUB socket connect.
/// The llm-d topic identifies the backend independently for each batch.
pub async fn run_bind_loop(endpoint: String, registry: crate::state::SharedRegistry) {
    use zeromq::{Socket, SocketRecv, SubSocket};
    let mut unmatched_batches = 0u64;
    let mut last_seq: std::collections::HashMap<String, Option<u64>> = Default::default();
    loop {
        let mut sub = SubSocket::new();
        // vLLM's `tcp://*:5557` form; the zeromq crate resolves only addresses.
        if let Err(e) = sub.bind(&endpoint.replace("://*:", "://0.0.0.0:")).await {
            tracing::warn!(endpoint = %endpoint, error = %e, "zmq gateway bind failed, retrying");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        if let Err(e) = sub.subscribe("").await {
            tracing::warn!(error = %e, "zmq gateway subscribe failed, retrying");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        tracing::info!(endpoint = %endpoint, "zmq bind gateway live");
        loop {
            let msg = match sub.recv().await {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(error = %e, "zmq bind gateway recv failed, rebinding");
                    break;
                }
            };
            let frames: Vec<Vec<u8>> = msg.into_vec().into_iter().map(|f| f.to_vec()).collect();
            if frames.len() < 3 {
                tracing::debug!(frames = frames.len(), "zmq bind gateway short message");
                continue;
            }
            let topic = String::from_utf8_lossy(&frames[0]);
            let Some(backend_id) = backend_for_topic(&registry, &topic) else {
                unmatched_batches += 1;
                tracing::debug!(topic = %topic, unmatched_batches, "zmq bind gateway skipped unmatched batch");
                continue;
            };
            if restarted(last_seq.entry(backend_id.clone()).or_default(), &frames[1]) {
                clear_restarted(&backend_id);
            }
            let ops = match decode_batch(&frames[2]) {
                Ok(o) => o,
                Err(e) => {
                    let head: String = frames[2].iter().take(48).map(|b| format!("{b:02x}")).collect();
                    tracing::debug!(topic = %topic, error = %e, head = %head, "zmq bind gateway decode failed");
                    continue;
                }
            };
            tracing::debug!(topic = %topic, backend = %backend_id, ops = ops.len(), "zmq bind gateway batch");
            for op in &ops {
                if let Some(ev) = to_kv_event(op, &backend_id) {
                    let n = crate::kv_events::apply_to_registered(&ev);
                    tracing::trace!(touched = n, op = ?op, "zmq bind gateway applied");
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// Test helper: build a map-form payload (mirrors msgspec tagged maps)
/// for decoder tests. Not the production path.
#[cfg(test)]
pub fn test_payload(events: Vec<rmpv::Value>) -> Vec<u8> {
    let batch = rmpv::Value::Array(vec![
        rmpv::Value::F64(1.0),
        rmpv::Value::Array(events),
        rmpv::Value::Nil,
    ]);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &batch).unwrap();
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    static GATEWAY_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn tagged(t: &str, hashes: Vec<rmpv::Value>) -> rmpv::Value {
        use rmpv::Value as V;
        V::Map(vec![
            (V::String("type".into()), V::String(t.into())),
            (V::String("block_hashes".into()), V::Array(hashes)),
        ].into_iter().collect())
    }

    fn tagged_stored(hashes: Vec<rmpv::Value>, token_ids: Vec<u32>, block_size: u64) -> rmpv::Value {
        use rmpv::Value as V;
        V::Map(vec![
            (V::String("type".into()), V::String("BlockStored".into())),
            (V::String("block_hashes".into()), V::Array(hashes)),
            (V::String("token_ids".into()), V::Array(token_ids.into_iter().map(|i| V::Integer(i.into())).collect())),
            (V::String("block_size".into()), V::Integer(block_size.into())),
        ].into_iter().collect())
    }

    #[test]
    fn decodes_stored_and_removed() {
        use rmpv::Value as V;
        let payload = test_payload(vec![
            tagged("BlockStored", vec![V::Integer(42.into()), V::String("ab".into())]),
            tagged("BlockRemoved", vec![V::Integer(7.into())]),
            tagged("AllBlocksCleared", vec![]),
        ]);
        let ops = decode_batch(&payload).unwrap();
        assert_eq!(ops.len(), 3);
        assert_eq!(ops[0], WireOp::Stored { hashes: vec!["42".into(), "ab".into()], parent: None, token_ids: vec![], block_size: 0, lora: None, salt: None });
        assert_eq!(ops[1], WireOp::Removed { hashes: vec!["7".into()] });
        assert_eq!(ops[2], WireOp::Cleared);
    }

    #[test]
    fn decodes_stored_token_ids_and_block_size() {
        use rmpv::Value as V;
        let payload = test_payload(vec![
            tagged_stored(vec![V::String("aa".into())], vec![0, 1, 2, 3], 16),
        ]);
        let ops = decode_batch(&payload).unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0], WireOp::Stored {
            hashes: vec!["aa".into()],
            parent: None,
            token_ids: vec![0, 1, 2, 3],
            block_size: 16,
            lora: None,
            salt: None,
        });
    }

    #[test]
    fn decodes_real_v032_encoder_bytes() {
        // Bytes produced by vLLM 0.32.0's own msgspec Encoder
        // (`vllm/distributed/kv_events.py` EventBatch with BlockStored[2 hashes]
        // + BlockRemoved + AllBlocksCleared), captured on Ryzen CPU venv.
        let payload = include_bytes!("testdata/kv_batch_v032.bin");
        let ops = decode_batch(payload).unwrap();
        assert_eq!(ops.len(), 3);
        // The real encoder bytes carry token_ids 0..16 + block_size 16.
        assert_eq!(ops[0], WireOp::Stored {
            hashes: vec!["01".repeat(32), "02".repeat(32)],
            parent: None,
            token_ids: (0..16).collect(),
            block_size: 16,
            lora: None,
            salt: None,
        });
        assert_eq!(ops[1], WireOp::Removed { hashes: vec!["01".repeat(32)] });
        assert_eq!(ops[2], WireOp::Cleared);
    }

    #[test]
    fn salted_roots_carry_their_salt_lora_roots_their_adapter() {
        // vLLM (Metal venv) msgspec bytes: a root stored under cache_salt
        // "tenant-salt", a LoRA-only root, and the salted root's child.
        let ops = decode_batch(include_bytes!("testdata/kv_batch_salted.bin")).unwrap();
        let scopes: Vec<_> = ops
            .iter()
            .map(|op| match op {
                WireOp::Stored { lora, salt, parent, .. } => (lora.clone(), salt.clone(), parent.is_some()),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            scopes,
            vec![
                (None, Some("tenant-salt".to_string()), false),
                (Some("my-adapter".to_string()), None, false),
                (None, None, true),
            ]
        );
    }


    #[test]
    fn decodes_positional_events_and_u64_hashes() {
        use rmpv::Value as V;
        let big = u64::MAX - 7; // > i64::MAX
        let stored = V::Array(vec![
            V::from("BlockStored"),
            V::Array(vec![V::from(big), V::from(5u64)]),
            V::from(9u64),
            V::Array((0u64..16).map(V::from).collect()),
            V::from(8u64),
            V::Nil,
        ]);
        let removed = V::Array(vec![V::from("BlockRemoved"), V::Array(vec![V::from(big)])]);
        let cleared = V::Array(vec![V::from("AllBlocksCleared")]);
        let batch = V::Array(vec![V::from(1.0f64), V::Array(vec![stored, removed, cleared])]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &batch).unwrap();
        let ops = decode_batch(&buf).unwrap();
        assert_eq!(ops, vec![
            WireOp::Stored { hashes: vec![big.to_string(), "5".into()], parent: Some("9".into()), token_ids: (0..16).collect(), block_size: 8, lora: None, salt: None },
            WireOp::Removed { hashes: vec![big.to_string()] },
            WireOp::Cleared,
        ]);
    }

    #[test]
    fn skips_garbage_fail_open() {
        assert!(decode_batch(b"not msgpack").is_err() || decode_batch(b"not msgpack").unwrap().is_empty());
        let payload = test_payload(vec![rmpv::Value::Integer(1.into())]);
        assert!(decode_batch(&payload).unwrap().is_empty());
    }

    #[test]
    fn maps_to_kv_events() {
        let op = WireOp::Stored { hashes: vec!["h1".into()], parent: None, token_ids: vec![1, 2], block_size: 16, lora: None, salt: None };
        let ev = to_kv_event(&op, "be-1").unwrap();
        match ev {
            crate::kv_events::KvEvent::Stored { backend_id, hashes, token_ids, block_size, .. } => {
                assert_eq!(backend_id, "be-1");
                assert_eq!(hashes, vec!["h1"]);
                assert_eq!(token_ids, vec![1, 2]);
                assert_eq!(block_size, 16);
            }
            _ => panic!("wrong mapping"),
        }
        assert!(to_kv_event(&WireOp::Stored { hashes: vec![], parent: None, token_ids: vec![], block_size: 0, lora: None, salt: None }, "b").is_none());
    }

    #[test]
    fn a_backend_at_a_new_address_is_resubscribed_and_reported() {
        let key = |id: &str, ep: &str| (id.to_string(), ep.to_string());
        let (mut subs, mut started, mut stopped) = (HashMap::new(), Vec::new(), 0);
        let wanted = HashSet::from([key("e1", "tcp://a:1"), key("e2", "tcp://b:1")]);
        assert!(sync_subs(&mut subs, wanted, |_| stopped += 1, |id, _| started.push(id.to_string())).is_empty());
        // e1 moved, e2 went away, e3 is new.
        let wanted = HashSet::from([key("e1", "tcp://c:1"), key("e3", "tcp://d:1")]);
        let moved = sync_subs(&mut subs, wanted, |_| stopped += 1, |id, _| started.push(id.to_string()));
        assert_eq!(moved, vec!["e1".to_string()]);
        assert_eq!(stopped, 2);
        started.sort();
        assert_eq!(started, ["e1", "e1", "e2", "e3"]);
        assert_eq!(subs.len(), 2);
    }

    #[test]
    fn lower_sequence_means_restart() {
        let seq = |n: u64| n.to_be_bytes();
        let mut last = None;
        assert!(!restarted(&mut last, &seq(0)));
        assert!(!restarted(&mut last, &seq(7))); // a gap is not a restart
        assert!(restarted(&mut last, &seq(0)));
        assert!(!restarted(&mut last, &seq(1)));
        assert!(!restarted(&mut last, b"bad")); // malformed: ignored, state kept
        assert!(restarted(&mut last, &seq(1)));
    }

    #[test]
    fn pull_endpoint_takes_the_backend_host() {
        assert_eq!(pull_endpoint("http://10.0.0.7:8000", 5557).as_deref(), Some("tcp://10.0.0.7:5557"));
        assert_eq!(pull_endpoint("http://vllm-0.vllm:8000/v1", 5557).as_deref(), Some("tcp://vllm-0.vllm:5557"));
        assert_eq!(pull_endpoint("http://[fd00::1]:8000", 5557).as_deref(), Some("tcp://[fd00::1]:5557"));
        assert_eq!(pull_endpoint("not a url", 5557), None);
    }

    #[test]
    fn parses_llmd_backend_topics() {
        let ip = "10.2.3.4".parse().unwrap();
        assert_eq!(parse_topic("kv@10.2.3.4:8000@model-a"), Some((ip, Some(8000))));
        assert_eq!(parse_topic("kv@10.2.3.4@model-a"), Some((ip, None)));
        for topic in [
            "",
            "kv@10.2.3.4@",
            "other@10.2.3.4@model-a",
            "kv@not-an-ip@model-a",
            "kv@10.2.3.1:not-a-port@model-a",
            "kv@10.2.3.4:70000@model-a",
            "kv@10.2.3.4@model-a@extra",
        ] {
            assert_eq!(parse_topic(topic), None, "topic: {topic}");
        }
    }

    #[test]
    fn resolves_backend_by_ip_and_optional_port() {
        let registry = crate::state::Registry::from_static(vec![
            ("be-a".into(), "http://10.2.3.4:8000".into(), "k8s".into(), "coupled".into()),
            ("be-b".into(), "http://10.2.3.4:8001".into(), "k8s".into(), "coupled".into()),
        ]);
        assert_eq!(backend_for_topic(&registry, "kv@10.2.3.4@m").as_deref(), Some("be-a"));
        assert_eq!(backend_for_topic(&registry, "kv@10.2.3.4:8001@m").as_deref(), Some("be-b"));
        assert_eq!(backend_for_topic(&registry, "kv@10.2.3.4:9000@m"), None);
        assert_eq!(backend_for_topic(&registry, "kv@10.9.9.9@m"), None);
        // Name form: the endpoint is a backend id.
        assert_eq!(backend_for_topic(&registry, "kv@be-b@m").as_deref(), Some("be-b"));
        assert_eq!(backend_for_topic(&registry, "kv@be-z@m"), None);
        assert_eq!(backend_for_topic(&registry, "kv@be-a@"), None);
        assert_eq!(backend_for_topic(&registry, "kv@@m"), None);
    }

    /// End-to-end through a real in-process ZMQ PUB/SUB pair (needs
    /// loopback TCP; run locally, not in CI): gateway receives a vLLM-shape
    /// batch and confirms it on the registered store.
    #[tokio::test]
    async fn gateway_applies_pub_batch_end_to_end() {
        use zeromq::{Socket, SocketSend, PubSocket, ZmqMessage};
        let _guard = GATEWAY_TEST_LOCK.lock().await;
        let store = crate::prefix_store::PrefixStore::default();
        crate::prefix_sync::maybe_attach(&store);
        let cfg = ZmqConfig {
            endpoint: "tcp://127.0.0.1:5571".into(),
            topic: "".into(),
            backend_id: "gw-be".into(),
            replay: None,
        };
        tokio::spawn(run_loop(cfg));
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let mut pub_ = PubSocket::new();
        pub_.bind("tcp://127.0.0.1:5571").await.unwrap();
        // PUB drops until the SUB subscription propagates; the retry loop
        // below covers the wait.
        let payload = test_payload(vec![tagged(
            "BlockStored",
            vec![rmpv::Value::String("gw-e2e-1".into())],
        )]);
        // Re-register ours (the bus is process-global; other tests may
        // have registered their own stores) and publish repeatedly until
        // applied: PUB drops until the SUB subscription propagates, and
        // propagation time varies per box.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut seq = 1u64;
        loop {
            crate::prefix_sync::maybe_attach(&store);
            let msg = ZmqMessage::try_from(vec![
                bytes::Bytes::from_static(b""),
                seq.to_be_bytes().to_vec().into(),
                payload.clone().into(),
            ])
            .unwrap();
            pub_.send(msg).await.unwrap();
            seq += 1;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let (d, _) = store.match_for(&["gw-e2e-1".to_string()], "gw-be");
            if d == 1 && store.confirmed_count() == 1 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "gateway never applied the batch");
        }
    }

    #[tokio::test]
    async fn bind_gateway_applies_pub_batch_end_to_end() {
        use zeromq::{Socket, SocketSend, PubSocket, ZmqMessage};
        let _guard = GATEWAY_TEST_LOCK.lock().await;
        let gateway_port = free_port();
        let backend_port = free_port();
        let endpoint = format!("tcp://127.0.0.1:{gateway_port}");
        let registry = std::sync::Arc::new(crate::state::Registry::from_static(vec![(
            "fleet-be".into(),
            format!("http://127.0.0.1:{backend_port}"),
            "k8s".into(),
            "coupled".into(),
        )]));
        let store = crate::prefix_store::PrefixStore::default();
        crate::prefix_sync::maybe_attach(&store);
        // The wildcard form vLLM's docs use must bind too.
        tokio::spawn(run_bind_loop(format!("tcp://*:{gateway_port}"), registry));
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;

        // llm-d publishers connect to the router-bound SUB socket.
        let mut pub_ = PubSocket::new();
        pub_.connect(&endpoint).await.unwrap();
        let topic = format!("kv@127.0.0.1:{backend_port}@m");
        let payload = test_payload(vec![tagged(
            "BlockStored",
            vec![rmpv::Value::String("gw-bind-e2e-1".into())],
        )]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut seq = 1u64;
        loop {
            crate::prefix_sync::maybe_attach(&store);
            let msg = ZmqMessage::try_from(vec![
                bytes::Bytes::from(topic.clone().into_bytes()),
                seq.to_be_bytes().to_vec().into(),
                payload.clone().into(),
            ])
            .unwrap();
            pub_.send(msg).await.unwrap();
            seq += 1;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let (d, _) = store.match_for(&["gw-bind-e2e-1".to_string()], "fleet-be");
            if d == 1 && store.confirmed_count() == 1 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "bind gateway never applied the batch");
        }
    }

    /// The running pull loop follows a backend to a new address: its old
    /// entries are cleared and events from the new subscription apply.
    #[tokio::test]
    async fn pull_loop_follows_a_backend_to_a_new_address() {
        use zeromq::{PubSocket, Socket};
        let _guard = GATEWAY_TEST_LOCK.lock().await;
        let port = free_port();
        let reg = |host: &str| ("pull-be".to_string(), format!("http://{host}:8000"), "k8s".to_string(), "coupled".to_string());
        let registry = std::sync::Arc::new(crate::state::Registry::from_static(vec![reg("127.0.0.1")]));
        let store = crate::prefix_store::PrefixStore::default();
        crate::prefix_sync::maybe_attach(&store);
        let mut pub_ = PubSocket::new();
        pub_.bind(&format!("tcp://127.0.0.1:{port}")).await.unwrap();
        tokio::spawn(run_pull_loop(port, registry.clone()));
        let mut seq = 1u64;
        publish_until(&store, &mut pub_, &mut seq, "pull-old").await;
        // Same backend, new address (the same publisher, reached by name).
        let (id, _, cluster, role) = reg("localhost");
        registry.upsert(id, "http://localhost:8000".into(), cluster, role);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while store.match_for(&["pull-old".to_string()], "pull-be").0 == 1 {
            assert!(std::time::Instant::now() < deadline, "old entries never cleared");
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        publish_until(&store, &mut pub_, &mut seq, "pull-new").await;
    }

    /// Publish a one-block batch until `hash` is credited to `pull-be`.
    async fn publish_until(store: &crate::prefix_store::PrefixStore, pub_: &mut zeromq::PubSocket, seq: &mut u64, hash: &str) {
        use zeromq::{SocketSend, ZmqMessage};
        let payload = test_payload(vec![tagged("BlockStored", vec![rmpv::Value::String(hash.into())])]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            crate::prefix_sync::maybe_attach(store);
            let frames = vec![bytes::Bytes::from_static(b""), seq.to_be_bytes().to_vec().into(), payload.clone().into()];
            pub_.send(ZmqMessage::try_from(frames).unwrap()).await.unwrap();
            *seq += 1;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            if store.match_for(&[hash.to_string()], "pull-be").0 == 1 {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{hash} never applied");
        }
    }

    /// vLLM's replay exchange: DEALER asks with a start sequence, ROUTER
    /// answers (topic, seq, payload) per batch, then seq -1.
    #[tokio::test]
    async fn replay_seeds_the_index_and_reports_its_range() {
        use zeromq::{RouterSocket, Socket, SocketRecv, SocketSend, ZmqMessage};
        let _guard = GATEWAY_TEST_LOCK.lock().await;
        let store = crate::prefix_store::PrefixStore::default();
        crate::prefix_sync::maybe_attach(&store);
        let endpoint = format!("tcp://127.0.0.1:{}", free_port());
        let mut router = RouterSocket::new();
        router.bind(&endpoint).await.unwrap();
        tokio::spawn(async move {
            let ask = router.recv().await.unwrap().into_vec();
            let (client, from) = (ask[0].clone(), u64::from_be_bytes(ask[2].as_ref().try_into().unwrap()));
            assert_eq!(from, 6, "asks only for what follows the last seen batch");
            for (seq, hash) in [(6u64, "replay-a"), (7, "replay-b")] {
                let payload = test_payload(vec![tagged("BlockStored", vec![rmpv::Value::String(hash.into())])]);
                let frames = vec![client.clone(), bytes::Bytes::new(), bytes::Bytes::new(), seq.to_be_bytes().to_vec().into(), payload.into()];
                router.send(ZmqMessage::try_from(frames).unwrap()).await.unwrap();
            }
            let end = vec![client, bytes::Bytes::new(), bytes::Bytes::new(), u64::MAX.to_be_bytes().to_vec().into(), bytes::Bytes::new()];
            router.send(ZmqMessage::try_from(end).unwrap()).await.unwrap();
        });
        crate::prefix_sync::maybe_attach(&store);
        let mut last = Some(5);
        assert_eq!(seed_from_replay(&endpoint, "replay-be", &mut last).await, Some((6, 7)));
        assert_eq!(last, Some(7));
        assert_eq!(store.match_for(&["replay-b".to_string()], "replay-be").0, 1);
    }
}
