//! Cancellation at actual Rust log-write -> kernel-fsync boundary.
//! This is a feature-gated test barrier BEFORE fsync, not a blocked kernel
//! fsync syscall or simulated power removal. Tests real OS process locks.
#![cfg(all(target_os = "linux", feature = "fault-injection"))]
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("atto-m5-fsync-gate-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn data(&self) -> PathBuf { self.0.join("partition") }
    fn gate(&self) -> PathBuf { self.0.join("gate") }
}
impl Drop for Scratch { fn drop(&mut self) { let _=fs::remove_dir_all(&self.0); } }
fn hex() -> String {
    let chars: Vec<u8> = GOLDEN.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let bytes: Vec<u8> = chars.chunks_exact(2).map(|p|
        u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap()).collect();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn start(data: &Path, gate: Option<&Path>) -> Child {
    let mut cmd = Command::new(BIN);
    cmd.arg("--data-dir").arg(data).stdin(Stdio::piped()).stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .env_remove("ATTO_KAFKA_TEST_FAULT").env_remove("ATTO_KAFKA_TEST_GATE_DIR");
    if let Some(gate) = gate {
        cmd.env("ATTO_KAFKA_TEST_FAULT", "BLOCK_BEFORE_LOG_FSYNC")
            .env("ATTO_KAFKA_TEST_GATE_DIR", gate);
    }
    cmd.spawn().unwrap()
}
fn line(out: &mut BufReader<ChildStdout>) -> String {
    let mut response = String::new();
    out.read_line(&mut response).unwrap();
    response.trim_end().to_string()
}
fn send(input: &mut ChildStdin, message: &str) {
    writeln!(input, "{message}").unwrap(); input.flush().unwrap();
}

#[test]
fn stalled_pre_fsync_write_keeps_exclusive_lease_then_sigkill_fences_worker() {
    let temp = Scratch::new();
    fs::create_dir(temp.gate()).unwrap();
    let mut writer = start(&temp.data(), Some(&temp.gate()));
    let mut out = BufReader::new(writer.stdout.take().unwrap());
    assert_eq!(line(&mut out), "RECOVERED 0 0");
    let mut input = writer.stdin.take().unwrap();
    send(&mut input, "ACTIVATE 1");
    assert_eq!(line(&mut out), "ACTIVE 1");
    send(&mut input, &format!("APPEND 0 1 {}", hex()));
    let started = Instant::now();
    while !temp.gate().join("reached").exists() {
        assert!(started.elapsed() < Duration::from_secs(8),
                "real Rust append never reached pre-fsync barrier");
        assert!(writer.try_wait().unwrap().is_none(), "disk worker exited before barrier");
        std::thread::sleep(Duration::from_millis(20));
    }
    // The child is blocked at a deterministic boundary after real file writes
    // and before the kernel's fdatasync; no SYNCED receipt is permitted.
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || { tx.send(line(&mut out)).unwrap(); });
    assert!(rx.recv_timeout(Duration::from_millis(350)).is_err(),
            "no early SYNCED while physical fsync is outstanding");

    let mut second = start(&temp.data(), None);
    let mut reject = BufReader::new(second.stdout.take().unwrap());
    assert_eq!(line(&mut reject), "", "second writer must not acquire locked lease");
    assert!(!second.wait().unwrap().success(), "concurrent supervisor must fail closed");
    assert!(writer.try_wait().unwrap().is_none(), "old worker must still own lease");

    writer.kill().unwrap(); // physical SIGKILL (not a synthetic Rust io::Error)
    assert!(!writer.wait().unwrap().success());
    assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), "",
               "no old generation ACK after SIGKILL");
    reader.join().unwrap();
    drop(input);

    let mut fresh = start(&temp.data(), None);
    let mut out = BufReader::new(fresh.stdout.take().unwrap());
    assert_eq!(line(&mut out), "RECOVERED 1 1",
               "fully written but unfsynced bytes remain in page cache after process kill");
    let mut input = fresh.stdin.take().unwrap();
    send(&mut input, "ACTIVATE 2");
    assert_eq!(line(&mut out), "ACTIVE 2");
    send(&mut input, "WATERMARK 2");
    assert_eq!(line(&mut out), "NEXT 1 2");
    send(&mut input, "APPEND 1 1 invalid");
    assert_eq!(line(&mut out), "", "old epoch must not be accepted by successor");
    assert!(!fresh.wait().unwrap().success());
    println!("M5_REAL_OS_SIGKILL_PRE_FSYNC_LEASE=EXECUTED_PASS no_ack=true");
}
