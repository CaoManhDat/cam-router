//! Shared chain-hash (block rolling blake3) used by router and mock.
//!
//! Single source of truth so mock-emitted KV events carry the exact hashes
//! the router scores. Both `src/main.rs` (`mod chain`) and `src/bin/mock.rs`
//! (`#[path] mod chain`) include this file.

/// Chars per block. 256 ≈ 64 tokens at 4 chars/token (llm-d approximate
/// default block is 64 tokens; tokens approximated by char ratio until
/// the tokenizer-block slice lands).
pub const BLOCK_CHARS: usize = 256;
/// Max blocks hashed per request: 4096 x 256 = 1M chars (~256k tokens).
/// The whole prompt, not just its head: agent traffic shares a system
/// prompt longer than any fixed head, and only the conversation after it
/// tells one session's KV cache from another's.
pub const MAX_BLOCKS: usize = 4096;
/// Max token-ID blocks per request: 16384 x 16 = 256k tokens. Token blocks
/// are 16 IDs to align with vLLM's default KV block size (events carry the
/// real `block_size`; see `VLLM_BLOCK_IDS`).
pub const MAX_TOKEN_BLOCKS: usize = 16384;
/// Dense checkpoints before the geometric ones start.
const DENSE_CHECKPOINTS: usize = 8;

/// Block depth of checkpoint `i`: 1..=8, then four per doubling
/// (10, 12, 14, 16, 20, 24, 28, 32, 40, ...). A match is then exact to
/// within 25% of the prompt while a 256k-token prompt indexes ~50 entries.
pub fn checkpoint_depth(i: usize) -> usize {
    if i < DENSE_CHECKPOINTS {
        return i + 1;
    }
    let j = i - DENSE_CHECKPOINTS;
    (5 + j % 4) << (j / 4 + 1)
}

/// Keep only checkpoint depths of a dense chain (`dense[d]` = prefix of
/// d+1 blocks). Values are unchanged, so checkpoints are a subset of the
/// dense keys that backend events confirm.
pub fn checkpoints(dense: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    let mut dense = dense.into_iter().enumerate();
    for i in 0.. {
        let depth = checkpoint_depth(i);
        let Some((_, h)) = dense.find(|(d, _)| d + 1 == depth) else {
            break;
        };
        out.push(h);
    }
    out
}

/// Dense rolling chain over 256-char blocks (fallback when no tokenizer is
/// loaded; `tokenize::chain_hashes_routed` picks). `hashes[i]` identifies
/// the prefix of the first i+1 blocks; a trailing partial block counts.
pub fn chain_hashes_chars(prompt: &str) -> Vec<String> {
    // Block boundaries every BLOCK_CHARS chars, sliced in place (no copy).
    let bounds = prompt
        .char_indices()
        .map(|(at, _)| at)
        .step_by(BLOCK_CHARS)
        .skip(1)
        .chain(std::iter::once(prompt.len()))
        .take(MAX_BLOCKS);
    let mut out: Vec<String> = Vec::new();
    let mut start = 0;
    for end in bounds {
        if end == start {
            break;
        }
        let prev = out.last().map(String::as_str).unwrap_or("");
        out.push(roll(prev, &prompt.as_bytes()[start..end]));
        start = end;
    }
    out
}

/// Rolling chain over token-ID blocks. Same roll, ID bytes as block data.
/// Capped at `MAX_TOKEN_BLOCKS` (the token path covers a wider head than
/// the char path's 8 blocks because its blocks are smaller).
pub fn chain_hashes_tokens<B: AsRef<[u32]>>(blocks: &[B]) -> Vec<String> {
    chain_hashes_tokens_from("", blocks)
}

/// Same chain continued after the block hashed `prev_hex` (a vLLM event's
/// parent block), so continuation blocks land on the same keys as a chain
/// hashed from the root.
pub fn chain_hashes_tokens_from<B: AsRef<[u32]>>(prev_hex: &str, blocks: &[B]) -> Vec<String> {
    let mut out = Vec::with_capacity(blocks.len().min(MAX_TOKEN_BLOCKS));
    let mut prev_hex = prev_hex.to_string();
    for ids in blocks.iter().take(MAX_TOKEN_BLOCKS) {
        let ids = ids.as_ref();
        let mut bytes = Vec::with_capacity(ids.len() * 4);
        for id in ids {
            bytes.extend_from_slice(&id.to_le_bytes());
        }
        out.push(roll(&prev_hex, &bytes));
        prev_hex = out.last().cloned().unwrap_or_default();
    }
    out
}

/// Root of a LoRA adapter's chains: the engine keys an adapter's KV blocks
/// apart from the base model's, so the index must too.
#[allow(dead_code)] // the mock binary shares this file and has no adapters
/// Chain root for blocks private to a LoRA adapter and/or a `cache_salt`
/// ("" for neither): the same request and its engine's events meet only
/// under the same adapter and salt, so tenants never match each other.
pub fn scope_root(lora: Option<&str>, salt: Option<&str>) -> String {
    let root = lora.map(|a| roll("", format!("lora:{a}").as_bytes())).unwrap_or_default();
    match salt {
        Some(s) => roll(&root, format!("salt:{s}").as_bytes()),
        None => root,
    }
}

fn roll(prev_hex: &str, block_bytes: &[u8]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(prev_hex.as_bytes());
    h.update(b"|");
    h.update(block_bytes);
    h.finalize().to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoints_are_dense_then_four_per_doubling() {
        let depths: Vec<usize> = (0..16).map(checkpoint_depth).collect();
        assert_eq!(depths, [1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 14, 16, 20, 24, 28, 32]);
        let dense: Vec<String> = (1..=21).map(|d| d.to_string()).collect();
        assert_eq!(checkpoints(dense), ["1", "2", "3", "4", "5", "6", "7", "8", "10", "12", "14", "16", "20"]);
    }

    #[test]
    fn whole_prompt_is_chained_with_a_partial_tail() {
        let long = "x".repeat(BLOCK_CHARS * 20 + 1);
        assert_eq!(chain_hashes_chars(&long).len(), 21);
        assert_eq!(chain_hashes_chars("").len(), 0);
        // Multi-byte chars split on char, not byte, boundaries.
        assert_eq!(chain_hashes_chars(&"é".repeat(BLOCK_CHARS + 1)).len(), 2);
    }

    #[test]
    fn rolling_prefix_property() {
        let a = "a".repeat(600);
        let b = format!("{}{}", "a".repeat(300), "b".repeat(300));
        let ha = chain_hashes_chars(&a);
        let hb = chain_hashes_chars(&b);
        assert_eq!(ha.len(), 3);
        assert_eq!(ha[0], hb[0]);
        assert_ne!(ha[1], hb[1]);
    }

    #[test]
    fn continuation_from_parent_matches_root_chain() {
        let blocks: Vec<Vec<u32>> = (0..3).map(|b| (b * 16..b * 16 + 16).collect()).collect();
        let whole = chain_hashes_tokens(&blocks);
        assert_eq!(chain_hashes_tokens_from(&whole[0], &blocks[1..]), whole[1..]);
    }

    #[test]
    fn token_path_rolls_and_chunks() {
        // Two 64-ID blocks: same first block, divergent second.
        let b1: Vec<u32> = (0..64).collect();
        let mut b2a = b1.clone();
        let mut b2b = b1.clone();
        b2a.extend(1000..1064);
        b2b.extend(2000..2064);
        let ha = chain_hashes_tokens(&[b1.clone(), b2a[64..].to_vec()]);
        let hb = chain_hashes_tokens(&[b1, b2b[64..].to_vec()]);
        assert_eq!(ha.len(), 2);
        assert_eq!(ha[0], hb[0]);
        assert_ne!(ha[1], hb[1]);
    }
}
