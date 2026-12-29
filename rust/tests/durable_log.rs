//! Host-only Rust crash oracle: no Java mock may be treated as an Atto durability proof.
use atto_kafka_wire_oracle::durable::{Ack, Config, Log};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
static SERIAL: AtomicUsize = AtomicUsize::new(0);
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("atto-kafka-storage-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn log(&self) -> PathBuf { self.0.join("partition") }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
fn batch(offset: u64) -> Vec<u8> {
    let h: Vec<u8> = GOLDEN.bytes().filter(|c| !c.is_ascii_whitespace()).collect();
    let mut b: Vec<u8> = h.chunks_exact(2).map(|p|
        u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap()).collect();
    b[0..8].copy_from_slice(&offset.to_be_bytes());
    b
}
fn cfg() -> Config {
    Config { max_batch_bytes: 256, max_segment_bytes: 320,
        max_total_bytes: 32768, max_segments: 128 }
}
fn segments(path: &Path, ext: &str) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(path).unwrap()
        .map(|e| e.unwrap().path()).filter(|p| p.to_string_lossy().ends_with(ext)).collect();
    files.sort();
    files
}
#[test]
fn fsync_rotation_and_restart_preserve_continuous_actor_offsets() {
    let temp = Scratch::new();
    {
        let mut log = Log::open(temp.log(), cfg()).unwrap();
        for offset in 0..120 {
            let receipt = log.append(offset, 3, &batch(offset), Ack::Fsync).unwrap();
            assert_eq!((receipt.offset, receipt.epoch, receipt.fsynced), (offset, 3, true));
        }
        assert!(log.segment_count() >= 40);
        assert_eq!(log.next_offset(), 120);
    }
    let mut log = Log::open(temp.log(), cfg()).unwrap();
    assert_eq!(log.next_offset(), 120);
    let stored = log.read_from(0, 120, 16384).unwrap();
    assert_eq!(stored.len(), 120);
    for (i, actual) in stored.iter().enumerate() { assert_eq!(*actual, batch(i as u64)); }
    log.append(120, 4, &batch(120), Ack::Fsync).unwrap();
    assert!(log.append(121, 3, &batch(121), Ack::Fsync).is_err());
}
#[test]
fn partial_header_requires_explicit_repair_without_deleting_bytes() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let file = segments(&root, ".log").pop().unwrap();
    let before = fs::metadata(&file).unwrap().len();
    OpenOptions::new().append(true).open(&file).unwrap()
        .write_all(b"ATK3\x00").unwrap();
    let observed = fs::read(&file).unwrap();
    assert_eq!(observed.len() as u64, before + 5);
    assert!(Log::open(&root, cfg()).is_err(), "no silent removal of uncertain ACK");
    assert_eq!(fs::read(&file).unwrap(), observed, "invalid tail retained");
}
#[test]
fn partial_payload_fails_closed_without_silent_offset_loss() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    log.append(1, 1, &batch(1), Ack::Write).unwrap();
    drop(log);
    let file = segments(&root, ".log").pop().unwrap();
    let data = fs::read(&file).unwrap();
    let boundary = 32 + batch(0).len();
    fs::write(&file, &data[..boundary + 45]).unwrap();
    let index = segments(&root, ".index").pop().unwrap();
    fs::write(&index, b"bad derived index").unwrap();
    let truncated = fs::read(&file).unwrap();
    let original_index = fs::read(&index).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "unknown commit state must fail closed");
    assert_eq!(fs::read(&file).unwrap(), truncated);
    assert_eq!(fs::read(&index).unwrap(), original_index);
}
#[test]
fn full_corruption_fails_instead_of_dropping_acknowledged_record() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let file = segments(&root, ".log").pop().unwrap();
    let mut bytes = fs::read(&file).unwrap();
    bytes[32 + 25] ^= 1;
    fs::write(&file, &bytes).unwrap();
    assert!(Log::open(&root, cfg()).is_err());
    assert_eq!(fs::read(file).unwrap(), bytes);
}
#[test]
fn forged_credible_length_cannot_trigger_torn_tail_discard() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let file = segments(&root, ".log").pop().unwrap();
    let mut bytes = fs::read(&file).unwrap();
    bytes[23] = 200; // length grows beyond EOF, but header CRC no longer authenticates
    fs::write(&file, &bytes).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "never truncate a CRC-invalid header");
    assert_eq!(fs::read(file).unwrap(), bytes, "preserve corrupted file for investigation");
}
#[test]
fn stale_epoch_gaps_duplicates_and_unstamped_batches_are_rejected() {
    let temp = Scratch::new();
    let mut log = Log::open(temp.log(), cfg()).unwrap();
    assert!(log.append(1, 1, &batch(1), Ack::Fsync).is_err());
    log.append(0, 7, &batch(0), Ack::Fsync).unwrap();
    assert!(log.append(0, 7, &batch(0), Ack::Fsync).is_err());
    assert!(log.append(1, 6, &batch(1), Ack::Fsync).is_err());
    assert!(log.append(1, 7, &batch(0), Ack::Fsync).is_err());
    log.append(1, 7, &batch(1), Ack::Fsync).unwrap();
}
#[test]
fn bounded_segments_memory_and_fetch() {
    let temp = Scratch::new();
    let mut config = cfg();
    config.max_segments = 1;
    let mut log = Log::open(temp.log(), config).unwrap();
    for offset in 0..3 { log.append(offset, 0, &batch(offset), Ack::Write).unwrap(); }
    assert!(log.append(3, 0, &batch(3), Ack::Write).is_err());
    assert_eq!(log.next_offset(), 3);
    assert!(log.read_from(0, 2, 150).is_err(), "poisoned instance must fail closed");
    drop(log);
    let recovered = Log::open(temp.log(), config).unwrap();
    assert_eq!(recovered.next_offset(), 3);
    assert_eq!(recovered.read_from(0, 2, 150).unwrap().len(), 2);
    assert!(recovered.read_from(0, 4097, 150).is_err());
}
#[test]
fn unexpected_segment_change_and_corrupt_header_are_fatal() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    for offset in 0..6 { log.append(offset, 0, &batch(offset), Ack::Fsync).unwrap(); }
    drop(log);
    let first = segments(&root, ".log").first().unwrap().clone();
    let mut bytes = fs::read(&first).unwrap();
    bytes[4] ^= 1;
    fs::write(&first, bytes).unwrap();
    assert!(Log::open(&root, cfg()).is_err());
}
#[test]
fn forged_index_cannot_change_offset_truth() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    for offset in 0..3 { log.append(offset, 0, &batch(offset), Ack::Fsync).unwrap(); }
    drop(log);
    let index = segments(&root, ".index").pop().unwrap();
    fs::write(&index, b"forged offset table").unwrap();
    let recovered = Log::open(&root, cfg()).unwrap();
    assert_eq!(recovered.next_offset(), 3);
    assert_eq!(fs::metadata(index).unwrap().len(), 3 * 16);
}
#[test]
fn ten_thousand_host_only_disk_records_with_bounded_paging() {
    let temp = Scratch::new();
    {
        let mut log = Log::open(temp.log(), Config::default()).unwrap();
        for offset in 0..10_000 {
            let ack = if offset == 9_999 { Ack::Fsync } else { Ack::Write };
            log.append(offset, 2, &batch(offset), ack).unwrap();
        }
        assert_eq!(log.next_offset(), 10_000);
    }
    let recovered = Log::open(temp.log(), Config::default()).unwrap();
    assert_eq!(recovered.next_offset(), 10_000);
    for page in 0..5 {
        let start = page * 2_000;
        let fetched = recovered.read_from(start, 2_000, 138_000).unwrap();
        assert_eq!(fetched.len(), 2_000);
        assert_eq!(fetched.first().unwrap(), &batch(start));
        assert_eq!(fetched.last().unwrap(), &batch(start + 1_999));
    }
    for offset in [0u64, 1023, 4095, 8191, 9999] {
        assert_eq!(recovered.read_from(offset, 1, 256).unwrap(), vec![batch(offset)]);
    }
}
#[test]
fn previously_fsynced_record_truncation_fails_closed_without_repairing_away_evidence() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    log.append(1, 1, &batch(1), Ack::Fsync).unwrap();
    drop(log);
    let segment = segments(&root, ".log").pop().unwrap();
    let old = fs::read(&segment).unwrap();
    // This looks identical to a normal interrupted tail without a durable
    // ACK ledger. The independently synced checkpoint must prevent deletion.
    let truncated = &old[..old.len() - 17];
    fs::write(&segment, truncated).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "acknowledged tail must not disappear");
    assert_eq!(fs::read(segment).unwrap(), truncated);
}
#[test]
fn incomplete_unacknowledged_tail_fails_closed_without_silent_truncation() {
    // Fail-closed (HEAD/ATK3 policy): even an unacknowledged torn tail is
    // never silently truncated on recovery; explicit repair is required.
    // The ack ledger still guarantees acknowledged offsets are never lost.
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    log.append(1, 1, &batch(1), Ack::Write).unwrap();
    drop(log);
    let segment = segments(&root, ".log").pop().unwrap();
    let old = fs::read(&segment).unwrap();
    let truncated = &old[..old.len() - 13];
    fs::write(&segment, truncated).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "torn tail must fail closed");
    assert_eq!(fs::read(segment).unwrap(), truncated, "torn bytes preserved");
}
#[test]
fn corrupt_or_missing_acknowledgment_checkpoint_is_fatal() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let path = root.join(".acked");
    let mut checkpoint = fs::read(&path).unwrap();
    assert_eq!(checkpoint.len(), 24);
    checkpoint[7] ^= 0x40;
    fs::write(&path, &checkpoint).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "corrupt ack ledger cannot be trusted");
    assert_eq!(fs::read(&path).unwrap(), checkpoint);
    fs::remove_file(path).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "missing durable ledger needs explicit migration");
}
#[test]
fn partial_acknowledgment_checkpoint_repair_preserves_previous_fsync() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let path = root.join(".acked");
    OpenOptions::new().append(true).open(&path).unwrap().write_all(b"AKC1\x00").unwrap();
    let recovered = Log::open(&root, cfg()).unwrap();
    assert_eq!(recovered.next_offset(), 1);
    assert_eq!(fs::metadata(&path).unwrap().len(), 24);
    assert_eq!(recovered.read_from(0, 1, 512).unwrap(), vec![batch(0)]);
}
#[test]
fn stale_or_duplicate_acknowledgment_checkpoint_is_fatal() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut log = Log::open(&root, cfg()).unwrap();
    log.append(0, 1, &batch(0), Ack::Fsync).unwrap();
    drop(log);
    let path = root.join(".acked");
    let old = fs::read(&path).unwrap();
    OpenOptions::new().append(true).open(&path).unwrap().write_all(&old).unwrap();
    assert!(Log::open(&root, cfg()).is_err(), "ledger offsets cannot regress or repeat");
}
#[cfg(unix)]
#[test]
fn symlinks_are_not_valid_partition_directories_or_segments() {
    use std::os::unix::fs::symlink;
    let temp = Scratch::new();
    let root = temp.log();
    symlink(&temp.0, &root).unwrap();
    assert!(Log::open(&root, cfg()).is_err());
    fs::remove_file(&root).unwrap();
    let log = Log::open(&root, cfg()).unwrap();
    drop(log);
    symlink(temp.0.join("missing"), root.join("00000000000000000000.log")).unwrap();
    assert!(Log::open(&root, cfg()).is_err());
}

#[test]
fn production_activation_bound_log_rejects_stale_or_future_epochs() {
    let temp = Scratch::new();
    let root = temp.log();
    let mut first = Log::open(&root, cfg()).unwrap();
    assert!(first.activate_epoch(0).is_err());
    first.activate_epoch(1).unwrap();
    assert!(first.activate_epoch(2).is_err(), "cannot rebind live writer");
    assert!(first.append(0, 0, &batch(0), Ack::Fsync).is_err(), "old generation rejected");
    assert!(first.append(0, 2, &batch(0), Ack::Fsync).is_err(), "future generation rejected");
    assert_eq!(first.append(0, 1, &batch(0), Ack::Fsync).unwrap().epoch, 1);
    drop(first);
    let mut second = Log::open(&root, cfg()).unwrap();
    assert_eq!(second.epoch(), 1, "old epoch from durable record recovered");
    assert!(second.activate_epoch(1).is_err(), "cannot re-activate stale epoch");
    second.activate_epoch(2).unwrap();
    assert!(second.append(1, 1, &batch(1), Ack::Fsync).is_err());
    assert_eq!(second.append(1, 2, &batch(1), Ack::Fsync).unwrap().epoch, 2);
    assert_eq!(second.next_offset(), 2);
    println!("ATK3_GENERATION_FENCED_LOG=EXECUTED_PASS");
}
