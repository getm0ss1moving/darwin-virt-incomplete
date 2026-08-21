use crate::protocol::{CommonBody, DeployBody};

pub const DEPLOYMENT_DIGEST_BYTES: usize = 32;

const DEPLOYMENT_DIGEST_DOMAIN: &[u8] = b"darwin-node-deployment-digest-v1\0";
const DEPLOY_CACHE_KEY_DOMAIN: &[u8] = b"darwin-node-deploy-cache-key-v1\0";
const DEPLOY_TEMPLATE_KEY_DOMAIN: &[u8] = b"darwin-node-deploy-template-key-v1\0";
const SHA256_INITIAL_STATE: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];
const SHA256_ROUND_CONSTANTS: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Extends the ordered identity of successful Deploy bodies for one task.
///
/// RPC request counters are intentionally excluded. Task/board identity, part
/// order, body length and every Deploy body byte are covered.
pub fn extend_deployment_digest(
    previous: Option<&[u8; DEPLOYMENT_DIGEST_BYTES]>,
    task_id: u32,
    board_node_id: u32,
    deploy_sequence: u32,
    deploy_body: &[u8],
) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
    let mut builder = DeploymentDigestBuilder::new(
        previous,
        task_id,
        board_node_id,
        deploy_sequence,
        deploy_body.len() as u64,
    );
    builder.update(deploy_body);
    builder.finalize()
}

#[derive(Debug)]
pub(crate) struct DeploymentDigestBuilder {
    sha256: Sha256,
}

impl DeploymentDigestBuilder {
    pub(crate) fn new(
        previous: Option<&[u8; DEPLOYMENT_DIGEST_BYTES]>,
        task_id: u32,
        board_node_id: u32,
        deploy_sequence: u32,
        deploy_body_bytes: u64,
    ) -> Self {
        let mut sha256 = Sha256::new();
        let task_id = task_id.to_le_bytes();
        let board_node_id = board_node_id.to_le_bytes();
        let deploy_sequence = deploy_sequence.to_le_bytes();
        let body_length = deploy_body_bytes.to_le_bytes();
        let previous_present = [u8::from(previous.is_some())];
        let previous = previous.copied().unwrap_or([0; DEPLOYMENT_DIGEST_BYTES]);
        for part in [
            DEPLOYMENT_DIGEST_DOMAIN,
            task_id.as_slice(),
            board_node_id.as_slice(),
            deploy_sequence.as_slice(),
            previous_present.as_slice(),
            previous.as_slice(),
            body_length.as_slice(),
        ] {
            sha256.update(part);
        }
        Self { sha256 }
    }

    pub(crate) fn update(&mut self, bytes: &[u8]) {
        self.sha256.update(bytes);
    }

    pub(crate) fn finalize(self) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
        self.sha256.finalize()
    }
}

pub fn deployment_digest_hex(digest: &[u8; DEPLOYMENT_DIGEST_BYTES]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(DEPLOYMENT_DIGEST_BYTES * 2);
    for byte in digest {
        output.push(HEX[usize::from(byte >> 4)] as char);
        output.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    output
}

/// Computes a domain-separated content identity for cache objects shared by
/// the Rust Cluster and Node implementations.
pub fn content_digest(domain: &[u8], content: &[u8]) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
    let mut builder = ContentDigestBuilder::new(domain, content.len() as u64);
    builder.update(content);
    builder.finalize()
}

#[derive(Debug)]
pub struct ContentDigestBuilder {
    sha256: Sha256,
    expected_content_bytes: u64,
    written_content_bytes: u64,
}

impl ContentDigestBuilder {
    pub fn new(domain: &[u8], content_bytes: u64) -> Self {
        let mut sha256 = Sha256::new();
        sha256.update(b"darwin-content-digest-v1\0");
        sha256.update(&(domain.len() as u64).to_le_bytes());
        sha256.update(domain);
        sha256.update(&content_bytes.to_le_bytes());
        Self {
            sha256,
            expected_content_bytes: content_bytes,
            written_content_bytes: 0,
        }
    }

    pub fn update(&mut self, content: &[u8]) {
        self.written_content_bytes = self
            .written_content_bytes
            .checked_add(content.len() as u64)
            .expect("content digest byte count exceeds u64");
        assert!(
            self.written_content_bytes <= self.expected_content_bytes,
            "content digest received more bytes than declared"
        );
        self.sha256.update(content);
    }

    pub fn finalize(self) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
        assert_eq!(
            self.written_content_bytes, self.expected_content_bytes,
            "content digest byte count differs from its declaration"
        );
        self.sha256.finalize()
    }
}

pub fn deploy_cache_key(
    task_id: u32,
    board_node_id: u32,
    deploy_body: &[u8],
) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
    sha256_parts(&[
        DEPLOY_CACHE_KEY_DOMAIN,
        &task_id.to_le_bytes(),
        &board_node_id.to_le_bytes(),
        &(deploy_body.len() as u64).to_le_bytes(),
        deploy_body,
    ])
}

/// Identifies immutable Deploy flits independently of task, board, DMA ports,
/// and synchronization endpoints. Unit ordering and phase boundaries remain
/// part of the identity so a binding cannot reinterpret the cached payload.
pub fn deploy_template_key(body: &DeployBody) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
    let mut sha256 = Sha256::new();
    sha256.update(DEPLOY_TEMPLATE_KEY_DOMAIN);
    update_common_template_key(&mut sha256, 1, &body.task_enable_flits);
    update_common_template_key(&mut sha256, 2, &body.task_disable_flits);
    update_common_template_key(&mut sha256, 3, &body.task_deploy_flits);
    sha256.finalize()
}

fn update_common_template_key(sha256: &mut Sha256, phase: u8, body: &CommonBody) {
    sha256.update(&[phase]);
    sha256.update(&(body.units.len() as u32).to_le_bytes());
    for unit in &body.units {
        sha256.update(&(unit.flits.len() as u64).to_le_bytes());
        for flit in &unit.flits {
            sha256.update(&flit.to_le_bytes());
        }
    }
}

fn sha256_parts(parts: &[&[u8]]) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
    let mut sha256 = Sha256::new();
    for part in parts {
        sha256.update(part);
    }
    sha256.finalize()
}

#[derive(Debug)]
struct Sha256 {
    state: [u32; 8],
    buffer: [u8; 64],
    buffer_len: usize,
    input_bytes: u64,
}

impl Sha256 {
    fn new() -> Self {
        Self {
            state: SHA256_INITIAL_STATE,
            buffer: [0; 64],
            buffer_len: 0,
            input_bytes: 0,
        }
    }

    fn update(&mut self, mut input: &[u8]) {
        self.input_bytes = self
            .input_bytes
            .checked_add(input.len() as u64)
            .expect("SHA-256 input length exceeds u64 bytes");

        if self.buffer_len != 0 {
            let copied = (64 - self.buffer_len).min(input.len());
            self.buffer[self.buffer_len..self.buffer_len + copied]
                .copy_from_slice(&input[..copied]);
            self.buffer_len += copied;
            input = &input[copied..];
            if self.buffer_len < 64 {
                return;
            }
            let block = self.buffer;
            self.compress(&block);
            self.buffer_len = 0;
        }

        while input.len() >= 64 {
            let block: &[u8; 64] = input[..64]
                .try_into()
                .expect("a 64-byte SHA-256 block was sliced");
            self.compress(block);
            input = &input[64..];
        }

        self.buffer[..input.len()].copy_from_slice(input);
        self.buffer_len = input.len();
    }

    fn finalize(mut self) -> [u8; DEPLOYMENT_DIGEST_BYTES] {
        let input_bits = self
            .input_bytes
            .checked_mul(8)
            .expect("SHA-256 bit length exceeds u64");
        let padding_len = if self.buffer_len < 56 {
            56 - self.buffer_len
        } else {
            120 - self.buffer_len
        };
        let mut padding = [0_u8; 64];
        padding[0] = 0x80;
        self.update(&padding[..padding_len]);
        self.update(&input_bits.to_be_bytes());
        debug_assert_eq!(self.buffer_len, 0);

        let mut output = [0_u8; DEPLOYMENT_DIGEST_BYTES];
        for (chunk, word) in output.chunks_exact_mut(4).zip(self.state) {
            chunk.copy_from_slice(&word.to_be_bytes());
        }
        output
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut words = [0_u32; 64];
        for (index, chunk) in block.chunks_exact(4).enumerate() {
            words[index] = u32::from_be_bytes(chunk.try_into().expect("four-byte SHA-256 word"));
        }
        for index in 16..64 {
            let sigma0 = words[index - 15].rotate_right(7)
                ^ words[index - 15].rotate_right(18)
                ^ (words[index - 15] >> 3);
            let sigma1 = words[index - 2].rotate_right(17)
                ^ words[index - 2].rotate_right(19)
                ^ (words[index - 2] >> 10);
            words[index] = words[index - 16]
                .wrapping_add(sigma0)
                .wrapping_add(words[index - 7])
                .wrapping_add(sigma1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for index in 0..64 {
            let sum1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let choice = (e & f) ^ ((!e) & g);
            let temporary1 = h
                .wrapping_add(sum1)
                .wrapping_add(choice)
                .wrapping_add(SHA256_ROUND_CONSTANTS[index])
                .wrapping_add(words[index]);
            let sum0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            let temporary2 = sum0.wrapping_add(majority);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temporary1);
            d = c;
            c = b;
            b = a;
            a = temporary1.wrapping_add(temporary2);
        }

        for (state, value) in self.state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *state = state.wrapping_add(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{DmaUnit, NodeSyncTarget};

    #[test]
    fn sha256_matches_standard_vectors_and_fragmentation() {
        assert_eq!(
            deployment_digest_hex(&sha256_parts(&[b""])),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            deployment_digest_hex(&sha256_parts(&[b"a", b"b", b"c"])),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn deployment_chain_covers_identity_order_and_body() {
        let first = extend_deployment_digest(None, 7, 0, 1, b"part-a");
        let second = extend_deployment_digest(Some(&first), 7, 0, 2, b"part-b");
        assert_eq!(
            second,
            extend_deployment_digest(Some(&first), 7, 0, 2, b"part-b")
        );
        assert_ne!(first, second);
        assert_ne!(
            second,
            extend_deployment_digest(Some(&first), 7, 1, 2, b"part-b")
        );
        assert_ne!(
            second,
            extend_deployment_digest(Some(&first), 7, 0, 3, b"part-b")
        );
        assert_ne!(
            second,
            extend_deployment_digest(Some(&first), 7, 0, 2, b"part-c")
        );
    }

    #[test]
    fn deploy_template_key_excludes_ports_sync_and_task_binding() {
        let body = |port, sync_port| DeployBody {
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0x10])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0x20])]),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![1, 2, 3, 4])]),
            sync_targets: vec![NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port,
                board_id: 1,
                node_id: 2,
                dma_port: [port as u8; 8],
            }],
        };

        let first = body(0, 6000);
        let rebound = body(3, 7000);
        assert_eq!(deploy_template_key(&first), deploy_template_key(&rebound));

        let mut changed = rebound;
        changed.task_deploy_flits.units[0].flits[2] ^= 1;
        assert_ne!(deploy_template_key(&first), deploy_template_key(&changed));
    }
}
