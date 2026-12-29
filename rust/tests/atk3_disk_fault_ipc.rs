//! Real OS child-process / Rust ATK3 fault gate. No Kafka or Atto doubles.
//! Compiled only with `--features fault-injection`.
#![cfg(feature = "fault-injection")]
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
static SERIAL: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("atto-atk3-ipc-fault-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn log(&self) -> PathBuf { self.0.join("partition") }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
fn record_hex(offset: u64) -> String {
    let source: Vec<u8> = GOLDEN.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut data: Vec<u8> = source.chunks_exact(2).map(|p|
        u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap()).collect();
    data[..8].copy_from_slice(&offset.to_be_bytes());
    let mut result = String::new();
    for b in data { result.push_str(&format!("{b:02x}")); }
    result
}
fn child(root: &Path, phase: Option<&str>) -> Child {
    let mut cmd = Command::new(BIN);
    cmd.arg("--data-dir").arg(root)
       .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
       .env_remove("ATTO_KAFKA_TEST_FAULT");
    if let Some(phase) = phase { cmd.env("ATTO_KAFKA_TEST_FAULT", phase); }
    cmd.spawn().unwrap()
}
fn read(reader: &mut BufReader<std::process::ChildStdout>) -> String {
    let mut out = String::new();
    reader.read_line(&mut out).unwrap();
    out.trim_end().to_string()
}
#[test]
fn real_disk_process_never_reports_synced_after_any_injected_failure() {
    for phase in [
        "BEFORE_ROTATE", "AFTER_ROTATE", "BEFORE_WRITE",
        "AFTER_HEADER_WRITE", "AFTER_PAYLOAD_WRITE", "AFTER_LOG_FSYNC",
        "AFTER_INDEX_WRITE", "AFTER_INDEX_FSYNC",
    ] {
        let tmp = Scratch::new();
        let mut writer = child(&tmp.log(), Some(phase));
        let mut out = BufReader::new(writer.stdout.take().unwrap());
        assert_eq!(read(&mut out), "RECOVERED 0 0");
        let mut input = writer.stdin.take().unwrap();
        writeln!(input, "ACTIVATE 1").unwrap();
        input.flush().unwrap();
        assert_eq!(read(&mut out), "ACTIVE 1");
        writeln!(input, "APPEND 0 1 {}", record_hex(0)).unwrap();
        input.flush().unwrap();
        assert_eq!(read(&mut out), "", "fault {phase}: no false SYNCED receipt");
        assert!(!writer.wait().unwrap().success(), "{phase}: must exit nonzero");

        let mut reopened = child(&tmp.log(), None);
        let mut replay = BufReader::new(reopened.stdout.take().unwrap());
        if phase == "AFTER_HEADER_WRITE" {
            assert_eq!(read(&mut replay), "", "torn ATK3 must not say RECOVERED");
            assert!(!reopened.wait().unwrap().success());
            let entry = tmp.log().join("00000000000000000000.log");
            assert_eq!(File::open(&entry).unwrap().metadata().unwrap().len(), 32,
                "torn header retained without truncation");
            continue;
        }
        let recovered = match phase {
            "BEFORE_ROTATE" | "AFTER_ROTATE" | "BEFORE_WRITE" => 0,
            _ => 1,
        };
        assert_eq!(read(&mut replay), format!("RECOVERED {recovered} 1"));
        let mut stdin = reopened.stdin.take().unwrap();
        writeln!(stdin, "ACTIVATE 2").unwrap();
        stdin.flush().unwrap();
        assert_eq!(read(&mut replay), "ACTIVE 2");
        writeln!(stdin, "WATERMARK 2").unwrap();
        stdin.flush().unwrap();
        assert_eq!(read(&mut replay), format!("NEXT {recovered} 2"));
        drop(stdin);
        assert!(reopened.wait().unwrap().success());
        println!("ATK3_OS_PROCESS_FAULT=PASS phase={phase} replay={recovered}");
    }
}
