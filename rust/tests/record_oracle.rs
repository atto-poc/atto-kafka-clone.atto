use atto_kafka_wire_oracle::{crc32c, inspect_magic2, inspect_produce_magic2};
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
fn golden() -> Vec<u8> {
    let h: Vec<u8> = GOLDEN.bytes().filter(|c| !c.is_ascii_whitespace()).collect();
    h.chunks_exact(2).map(|pair| {
        u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()
    }).collect()
}
fn with_recrc(b: &mut [u8]) {
    let c = crc32c(&b[21..]).to_be_bytes();
    b[17..21].copy_from_slice(&c);
}
#[test] fn standard_crc32c_vector() {
    assert_eq!(crc32c(b"123456789"), 0xe3069283);
}
#[test] fn known_magic2_batch() {
    let b = golden();
    assert_eq!(b.len(), 69);
    let info = inspect_magic2(&b).unwrap();
    assert_eq!((info.base_offset,info.last_offset_delta,info.record_count,info.leader_epoch), (0,0,1,0));
}
#[test] fn all_crc_covered_byte_mutations_rejected() {
    let b = golden();
    for i in 21..b.len() {
        let mut m = b.clone();
        m[i] ^= 1;
        assert!(inspect_magic2(&m).is_err(), "CRC mutation at {i}");
    }
}
#[test] fn all_truncations_rejected() {
    let b = golden();
    for n in 0..b.len() {
        assert!(inspect_magic2(&b[..n]).is_err(), "truncation at {n}");
    }
}
#[test] fn crc_correct_but_semantically_invalid_rejected() {
    let b = golden();
    for (position, value) in [(22,1u8),(22,0x10),(22,0x20),(60,2),(66,8),(61,0x80)] {
        let mut m = b.clone();
        m[position] = value;
        with_recrc(&mut m);
        assert!(inspect_magic2(&m).is_err(), "semantic mutation pos={position} value={value}");
    }
}
#[test] fn bounded_deterministic_fuzz_never_panics() {
    let mut seed=0x9e3779b97f4a7c15u64;
    for _ in 0..5000 {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
        let mut raw=vec![0u8; (seed as usize) % 128];
        for b in &mut raw {
            seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17;
            *b=seed as u8;
        }
        let _ = inspect_magic2(&raw);
    }
}

#[test]
fn compacted_storage_and_produce_profiles_are_distinct() {
    let original = golden();
    assert!(inspect_produce_magic2(&original).is_ok());
    let mut sparse_tail = original.clone();
    sparse_tail[23..27].copy_from_slice(&3i32.to_be_bytes());
    with_recrc(&mut sparse_tail);
    assert_eq!(inspect_magic2(&sparse_tail).unwrap().last_offset_delta, 3);
    assert!(inspect_produce_magic2(&sparse_tail).is_err());
    let mut sparse_first = original.clone();
    sparse_first[23..27].copy_from_slice(&1i32.to_be_bytes());
    sparse_first[64] = 2;
    with_recrc(&mut sparse_first);
    assert!(inspect_magic2(&sparse_first).is_ok());
    assert!(inspect_produce_magic2(&sparse_first).is_err());
    let mut empty = sparse_tail[..61].to_vec();
    empty[8..12].copy_from_slice(&49i32.to_be_bytes());
    empty[57..61].copy_from_slice(&0i32.to_be_bytes());
    with_recrc(&mut empty);
    assert_eq!(inspect_magic2(&empty).unwrap().record_count, 0);
    assert!(inspect_produce_magic2(&empty).is_err());
    let mut overflow = sparse_tail;
    overflow[..8].copy_from_slice(&i64::MAX.to_be_bytes());
    assert!(inspect_magic2(&overflow).is_err());
    assert!(inspect_produce_magic2(&overflow).is_err());
    let mut boundary = original;
    boundary[..8].copy_from_slice(&i64::MAX.to_be_bytes());
    assert_eq!(inspect_magic2(&boundary).unwrap().base_offset, i64::MAX);
    assert!(inspect_produce_magic2(&boundary).is_ok());
}
