//! Deterministic physical cut points on the real ATK3 Rust implementation.
//! The hooks exist only in an explicitly opted-in test feature; no host double.
#![cfg(feature = "fault-injection")]
use atto_kafka_wire_oracle::durable::{Ack, Config, FaultPhase, Log};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static SERIAL: AtomicU64 = AtomicU64::new(0);
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("atto-atk3-fault-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn log(&self) -> PathBuf { self.0.join("partition") }
}
impl Drop for Scratch {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

fn record(offset: u64) -> Vec<u8> {
    let bytes: Vec<u8> = GOLDEN.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut result: Vec<u8> = bytes.chunks_exact(2).map(|pair|
        u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()).collect();
    result[..8].copy_from_slice(&offset.to_be_bytes());
    result
}
fn cfg() -> Config {
    Config { max_batch_bytes: 256, max_segment_bytes: 320,
        max_total_bytes: 32 * 1024, max_segments: 128 }
}

#[test]
fn every_physical_failure_is_poisoned_and_recovered_or_refused() {
    let phases = [
        FaultPhase::BeforeRotate, FaultPhase::AfterRotate,
        FaultPhase::BeforeWrite, FaultPhase::AfterHeaderWrite,
        FaultPhase::AfterPayloadWrite, FaultPhase::AfterLogFsync,
        FaultPhase::AfterIndexWrite, FaultPhase::AfterIndexFsync,
    ];
    for phase in phases {
        let temp = Scratch::new();
        let root = temp.log();
        let mut log = Log::open(&root, cfg()).unwrap();
        let mut injected = 0;
        let err = log.append_fault_injected(0, 9, &record(0), Ack::Fsync, |observed| {
            if observed == phase {
                injected += 1;
                Err(std::io::Error::other("deterministic physical storage fault"))
            } else { Ok(()) }
        });
        assert!(err.is_err(), "fault {phase:?} must reject receipt");
        assert_eq!(injected, 1, "point {phase:?} must be reached once");
        assert!(log.append(0, 9, &record(0), Ack::Fsync).is_err(),
                "uncertain disk instance must remain poisoned");
        drop(log);

        if phase == FaultPhase::AfterHeaderWrite {
            let entry = root.join("00000000000000000000.log");
            let before = fs::read(&entry).unwrap();
            assert_eq!(before.len(), 32, "injected complete header only");
            assert!(Log::open(&root, cfg()).is_err(),
                    "torn header or payload must refuse startup");
            assert_eq!(fs::read(entry).unwrap(), before,
                    "no silent truncation of uncertain append");
            continue;
        }

        let visible = match phase {
            FaultPhase::BeforeRotate | FaultPhase::AfterRotate | FaultPhase::BeforeWrite => 0,
            FaultPhase::AfterHeaderWrite => unreachable!(),
            _ => 1,
        };
        let mut reopened = Log::open(&root, cfg()).unwrap();
        assert_eq!(reopened.next_offset(), visible, "replay {phase:?}");
        let actual = reopened.read_from(0, 2, 512).unwrap();
        assert_eq!(actual.len() as u64, visible);
        if visible > 0 {
            assert_eq!(actual[0], record(0), "Kafka payload was byte-exact");
            assert_eq!(reopened.epoch(), 9, "persisted epoch must be recovered");
            assert!(reopened.append(1, 8, &record(1), Ack::Fsync).is_err(),
                    "stale epoch 8 cannot override durable epoch 9");
        }
        assert_eq!(reopened.append(visible, 9, &record(visible), Ack::Fsync)
                   .unwrap().offset, visible,
                   "actor-issued offset continues after recovery");
        assert_eq!(reopened.next_offset(), visible + 1);
        println!("ATK3_FAULT_RECOVERY=PASS phase={phase:?} replay={visible}");
    }
}

#[test]
fn interrupted_rotation_never_loses_prior_acknowledged_offsets() {
    for phase in [FaultPhase::BeforeRotate, FaultPhase::AfterRotate] {
        let temp = Scratch::new();
        let root = temp.log();
        let mut log = Log::open(&root, cfg()).unwrap();
        for offset in 0..3 {
            log.append(offset, 5, &record(offset), Ack::Fsync).unwrap();
        }
        let mut reached = 0;
        assert!(log.append_fault_injected(3, 5, &record(3), Ack::Fsync, |observed| {
            if observed == phase {
                reached += 1;
                Err(std::io::Error::other("rotation fault"))
            } else { Ok(()) }
        }).is_err());
        assert_eq!(reached, 1);
        drop(log);
        let mut reopened = Log::open(&root, cfg()).unwrap();
        assert_eq!(reopened.next_offset(), 3, "only old fsynced offsets survive");
        assert_eq!(reopened.read_from(0, 3, 4096).unwrap(),
                   (0..3).map(record).collect::<Vec<_>>());
        assert!(reopened.append(3, 4, &record(3), Ack::Fsync).is_err(),
                "epoch cannot rewind after rotation");
        assert_eq!(reopened.append(3, 5, &record(3), Ack::Fsync)
                   .unwrap().offset, 3);
        println!("ATK3_ROTATION_FAULT=PASS phase={phase:?}");
    }
}

#[test]
fn missing_or_malicious_derived_index_never_controls_offsets() {
    for variant in ["missing", "forged"] {
        let temp = Scratch::new();
        let root = temp.log();
        let mut log = Log::open(&root, cfg()).unwrap();
        for offset in 0..2 {
            log.append(offset, 2, &record(offset), Ack::Fsync).unwrap();
        }
        drop(log);
        let index = root.join("00000000000000000000.index");
        if variant == "missing" { fs::remove_file(&index).unwrap(); }
        else {
            let mut corrupted = OpenOptions::new().write(true).truncate(true)
                .open(&index).unwrap();
            corrupted.write_all(b"malicious invalid index").unwrap();
        }
        let recovered = Log::open(&root, cfg()).unwrap();
        assert_eq!(recovered.next_offset(), 2);
        assert_eq!(recovered.read_from(0, 2, 1024).unwrap(),
                   vec![record(0), record(1)]);
        assert_eq!(fs::metadata(index).unwrap().len(), 32);
    }
}
