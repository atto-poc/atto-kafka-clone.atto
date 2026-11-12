//! HOST-ONLY tests of the durable admission epoch ledger.
//! Not an Atto guest test nor an actual hardware power-loss test.
use atto_kafka_wire_oracle::supervisor_epoch::EpochLedger;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
static SERIAL: AtomicUsize = AtomicUsize::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "atto-kafka-supervisor-epoch-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
#[test]
fn generation_survives_zero_write_restart_and_increases_monotonically() {
    let scratch = Scratch::new();
    let mut one = EpochLedger::open(&scratch.0, 0, false).unwrap();
    assert_eq!(one.current(), 0);
    assert_eq!(one.advance().unwrap(), 1);
    drop(one);
    let mut two = EpochLedger::open(&scratch.0, 0, false).unwrap();
    assert_eq!(two.current(), 1);
    assert_eq!(two.advance().unwrap(), 2);
    drop(two);
    let mut three = EpochLedger::open(&scratch.0, 0, false).unwrap();
    assert_eq!(three.advance().unwrap(), 3);
    assert_eq!(fs::metadata(scratch.0.join(".supervisor_epoch")).unwrap().len(), 64);
}
#[test]
fn cannot_restore_epoch_from_less_than_last_durable_record_epoch() {
    let scratch = Scratch::new();
    let mut ledger = EpochLedger::open(&scratch.0, 0, false).unwrap();
    assert_eq!(ledger.advance().unwrap(), 1);
    drop(ledger);
    assert!(EpochLedger::open(&scratch.0, 2, true).is_err());
    assert_eq!(EpochLedger::open(&scratch.0, 1, true).unwrap().current(), 1);
}
#[test]
fn missing_epoch_on_existing_partition_requires_explicit_offline_migration() {
    let scratch = Scratch::new();
    assert!(EpochLedger::open(&scratch.0, 0, true).is_err());
    assert!(!scratch.0.join(".supervisor_epoch").exists());
}
#[test]
fn corrupt_torn_and_duplicate_frames_are_not_repaired_by_generation_reuse() {
    for fault in ["corrupt", "torn", "duplicate", "rollback"] {
        let scratch = Scratch::new();
        let mut ledger = EpochLedger::open(&scratch.0, 0, false).unwrap();
        assert_eq!(ledger.advance().unwrap(), 1);
        assert_eq!(ledger.advance().unwrap(), 2);
        drop(ledger);
        let path = scratch.0.join(".supervisor_epoch");
        let mut data = fs::read(&path).unwrap();
        match fault {
            "corrupt" => { data[23] ^= 0x80; }
            "torn" => { data.pop(); }
            "duplicate" => { data.extend_from_within(16..32); }
            "rollback" => {
                // A complete first record is indistinguishable from genuine
                // earlier filesystem state without an external monotonic root.
                // This negative test passes a known newer log epoch to fence it.
                data.truncate(16);
                fs::write(&path, &data).unwrap();
                assert!(EpochLedger::open(&scratch.0, 2, true).is_err());
                continue;
            }
            _ => unreachable!(),
        }
        fs::write(&path, &data).unwrap();
        assert!(EpochLedger::open(&scratch.0, 0, true).is_err(), "{fault}");
        assert_eq!(fs::read(&path).unwrap(), data, "preserve ledger corruption");
    }
}
#[cfg(unix)]
#[test]
fn symlink_epoch_file_is_rejected_without_modifying_target() {
    use std::os::unix::fs::symlink;
    let scratch = Scratch::new();
    let target = scratch.0.join("protected");
    fs::write(&target, b"KEEP").unwrap();
    symlink(&target, scratch.0.join(".supervisor_epoch")).unwrap();
    assert!(EpochLedger::open(&scratch.0, 0, false).is_err());
    assert_eq!(fs::read(&target).unwrap(), b"KEEP");
}
#[test]
fn zero_length_epoch_file_after_activation_never_reuses_generation() {
    let scratch = Scratch::new();
    let mut ledger = EpochLedger::open(&scratch.0, 0, false).unwrap();
    assert_eq!(ledger.advance().unwrap(), 1);
    drop(ledger);
    let path = scratch.0.join(".supervisor_epoch");
    fs::write(&path, &[]).unwrap();
    assert!(EpochLedger::open(&scratch.0, 0, false).is_err(),
        "truncation to empty cannot be mistaken for a brand-new ledger");
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
}
#[test]
fn malformed_checkpoint_file_is_not_accepted_after_empty_write() {
    let scratch = Scratch::new();
    let path = scratch.0.join(".supervisor_epoch");
    let mut file = OpenOptions::new().create_new(true).write(true).open(&path).unwrap();
    file.write_all(b"EPS1").unwrap();
    file.sync_all().unwrap();
    assert!(EpochLedger::open(&scratch.0, 0, false).is_err());
}
