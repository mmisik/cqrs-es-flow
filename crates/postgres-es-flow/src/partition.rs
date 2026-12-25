use cqrs_es_flow::FlowError;
use sha2::{Digest, Sha256};

/// Selects a zero-based stream partition, matching SQL `flow_partition_v1`.
/// Frame both UTF-8 fields with big-endian byte lengths, then reduce the
/// first unsigned big-endian SHA-256 word modulo the count (1 through 1024).
pub fn partition_v1(kind: &str, id: &str, count: i32) -> Result<i32, FlowError> {
    if !(1..=1024).contains(&count) {
        return Err(FlowError::Invalid("invalid partition count".into()));
    }
    let mut hash = Sha256::new();
    for field in [kind, id] {
        let size = i32::try_from(field.len())
            .map_err(|_| FlowError::Invalid("oversized routing field".into()))?;
        if field.contains('\0') {
            return Err(FlowError::Invalid("NUL in routing field".into()));
        }
        hash.update(size.to_be_bytes());
        hash.update(field.as_bytes());
    }
    let d = hash.finalize();
    let word = u32::from_be_bytes([d[0], d[1], d[2], d[3]]);
    Ok((word % count as u32) as i32)
}
