//! Independent read-only Rust oracle for the ATK1 fsync segment envelope.
//! No broker or disk writer lives in Rust; checks both physical CRC and Kafka CRC.
use crate::{crc32c, inspect_magic2};

const MAGIC: &[u8; 4] = b"ATK1";
const HEADER: usize = 20;
const MAX_BATCH: usize = 64 * 1024;

pub fn scan_segment(bytes: &[u8], first_offset: u64) -> Result<u64, &'static str> {
    if bytes.len() > 32 * 1024 * 1024 { return Err("oversize segment"); }
    let mut pos = 0;
    let mut expected = first_offset;
    while pos < bytes.len() {
        if bytes.len() - pos < HEADER { return Err("torn header"); }
        let header = &bytes[pos..pos + HEADER];
        if &header[0..4] != MAGIC { return Err("record magic"); }
        let offset = u64::from_be_bytes(header[4..12].try_into().map_err(|_| "offset")?);
        if offset != expected || offset > i64::MAX as u64 { return Err("offset gap/duplicate"); }
        let length = u32::from_be_bytes(header[12..16].try_into().map_err(|_| "length")?) as usize;
        if !(61..=MAX_BATCH).contains(&length)
            || length > bytes.len() - pos - HEADER {
            return Err("torn or invalid batch length");
        }
        let payload = &bytes[pos + HEADER..pos + HEADER + length];
        let checksum = u32::from_be_bytes(header[16..20].try_into().map_err(|_| "crc")?);
        let mut checked = Vec::with_capacity(12 + length);
        checked.extend_from_slice(&header[4..16]);
        checked.extend_from_slice(payload);
        if crc32c(&checked) != checksum { return Err("disk CRC32C"); }
        let batch = inspect_magic2(payload)?;
        if batch.record_count != 1 || batch.last_offset_delta != 0 {
            return Err("unsupported durable batch layout");
        }
        expected = expected.checked_add(1).ok_or("offset overflow")?;
        pos += HEADER + length;
    }
    Ok(expected)
}

/// Independent oracle across segment boundaries; segment start offsets
/// are inputs from the directory listing, NOT inferred from Kafka payloads.
/// Initial empty segment is valid only for a newly created empty log.
/// Any later empty/torn segment or filename/offset discontinuity fails closed.
pub fn scan_segments(segments: &[(u64, &[u8])]) -> Result<u64, &'static str> {
    if segments.is_empty() { return Ok(0); }
    let mut expected = 0;
    for (index, (start, payload)) in segments.iter().enumerate() {
        if *start != expected { return Err("segment offset gap/duplicate"); }
        if payload.is_empty() && !(index == 0 && segments.len() == 1) {
            return Err("empty durable segment");
        }
        expected = scan_segment(payload, expected)?;
    }
    Ok(expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn golden() -> Vec<u8> {
        let ascii = include_str!("../../fixtures/kafka_magic2_one_record.hex").trim();
        ascii.as_bytes().chunks_exact(2).map(|pair| {
            let s = std::str::from_utf8(pair).unwrap();
            u8::from_str_radix(s, 16).unwrap()
        }).collect()
    }
    fn entry(offset: u64, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"ATK1");
        out.extend_from_slice(&offset.to_be_bytes());
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        let mut checked = out[4..16].to_vec();
        checked.extend_from_slice(payload);
        out.extend_from_slice(&crc32c(&checked).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }
    #[test]
    fn restart_and_offset_sequence() {
        let batch = golden();
        let mut segment = Vec::new();
        for offset in 0..123 { segment.extend(entry(offset, &batch)); }
        assert_eq!(scan_segment(&segment, 0), Ok(123));
        assert_eq!(scan_segment(&segment, 1), Err("offset gap/duplicate"));
    }
    #[test]
    fn torn_tail_and_bad_crc_fail_closed() {
        let good = entry(0, &golden());
        for length in 1..good.len() {
            assert!(scan_segment(&good[..length], 0).is_err(), "torn at {}", length);
        }
        let mut bad = good.clone();
        bad[HEADER + 25] ^= 0x71;
        assert_eq!(scan_segment(&bad, 0), Err("disk CRC32C"));
        let mut bad = good.clone();
        bad[0] ^= 1;
        assert_eq!(scan_segment(&bad, 0), Err("record magic"));
    }
    #[test]
    fn corrupted_kafka_payload_with_recalculated_disk_crc_fails() {
        let mut batch = golden();
        batch[25] ^= 0x12;
        let wrapped = entry(0, &batch);
        assert!(scan_segment(&wrapped, 0).is_err());
    }
    #[test]
    fn arbitrary_mutation_never_silently_validates() {
        let mut seed = 0x34ea_6743_u64;
        let source = entry(0, &golden());
        for _ in 0..1000 {
            seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
            let mut candidate = source.clone();
            let at = (seed as usize) % candidate.len();
            candidate[at] ^= 1 << ((seed >> 12) & 7);
            assert!(scan_segment(&candidate, 0).is_err(), "mutation at {}", at);
        }
    }
    #[test]
    fn fsync_commit_boundaries_independent_bytes_oracle() {
        // Synthetic cut points correspond to the Java injected phase names.
        // A valid complete file is NOT proof of power-loss durable fsync.
        let full = entry(0, &golden());
        let empty = vec![(0, &[][..])];
        assert_eq!(scan_segments(&empty), Ok(0)); // AFTER_PREPARE, BEFORE_WRITE
        for cut in 1..full.len() {
            let prefix = &full[..cut];
            assert!(scan_segments(&[(0, prefix)]).is_err(),
                    "header/payload cut {cut} must fail closed");
        }
        for phase in ["AFTER_PAYLOAD_WRITE", "AFTER_FSYNC",
                      "BEFORE_COMMIT", "AFTER_COMMIT"] {
            assert_eq!(scan_segments(&[(0, &full)]), Ok(1), "{phase}");
        }
        // Corruption after a successful write is never classified as empty.
        let mut damaged = full.clone();
        damaged[20] ^= 0xff;
        assert!(scan_segments(&[(0, &damaged)]).is_err());
    }

    #[test]
    fn segment_rotation_recovery_duplicate_and_gap_refused() {
        let first = entry(0, &golden());
        let second = entry(1, &golden());
        assert_eq!(scan_segments(&[(0, &first), (1, &second)]), Ok(2));
        assert_eq!(scan_segments(&[(0, &first), (2, &second)]),
                   Err("segment offset gap/duplicate"));
        assert_eq!(scan_segments(&[(0, &first), (0, &second)]),
                   Err("segment offset gap/duplicate"));
        assert_eq!(scan_segments(&[(0, &first), (1, &[])]),
                   Err("empty durable segment"));
        for cut in 1..second.len() {
            assert!(scan_segments(&[(0, &first), (1, &second[..cut])]).is_err());
        }
        let mut duplicated = second.clone();
        duplicated[4..12].copy_from_slice(&0u64.to_be_bytes());
        assert!(scan_segments(&[(0, &first), (1, &duplicated)]).is_err());
    }

    #[test]
    fn offset_mutation_with_valid_disk_crc_rejected() {
        let mut record = entry(0, &golden());
        record[4..12].copy_from_slice(&9u64.to_be_bytes());
        let mut crc_input = record[4..16].to_vec();
        crc_input.extend_from_slice(&record[20..]);
        record[16..20].copy_from_slice(&crc32c(&crc_input).to_be_bytes());
        assert_eq!(scan_segment(&record, 0), Err("offset gap/duplicate"));
    }

}
