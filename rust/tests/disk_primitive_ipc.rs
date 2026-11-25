//! End-to-end HOST-ONLY test of the Rust disk primitive and OS writer lease.
//! Uses real child processes, pipe EOF, forced termination and real files.
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
static SERIAL: AtomicUsize = AtomicUsize::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("atto-kafka-ipc-{}-{}",
            std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn log(&self) -> PathBuf { self.0.join("partition") }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
fn hex(offset: u64) -> String {
    let mut b: Vec<u8> = GOLDEN.bytes().filter(|c| !c.is_ascii_whitespace())
        .collect::<Vec<_>>().chunks_exact(2).map(|x|
            u8::from_str_radix(std::str::from_utf8(x).unwrap(), 16).unwrap()).collect();
    b[..8].copy_from_slice(&offset.to_be_bytes());
    let mut encoded = String::new();
    for v in b { encoded.push_str(&format!("{v:02x}")); }
    encoded
}
struct Server { child: Child, input: BufWriter<ChildStdin>, output: BufReader<ChildStdout> }
impl Server {
    fn start(root: &Path) -> Self {
        let mut child = Command::new(BIN).arg("--data-dir").arg(root)
            .stdin(Stdio::piped()).stdout(Stdio::piped())
            .stderr(Stdio::inherit()).spawn().unwrap();
        let input = BufWriter::new(child.stdin.take().unwrap());
        let output = BufReader::new(child.stdout.take().unwrap());
        Self { child, input, output }
    }
    fn line(&mut self) -> String {
        let mut s = String::new();
        self.output.read_line(&mut s).unwrap();
        s.trim_end().to_owned()
    }
    fn command(&mut self, text: &str) -> String {
        writeln!(self.input, "{text}").unwrap();
        self.input.flush().unwrap();
        self.line()
    }
}
impl Drop for Server {
    fn drop(&mut self) { let _ = self.child.kill(); let _ = self.child.wait(); }
}
#[test]
fn fsync_ack_survives_sigkill_and_restarts_at_actor_supplied_offset() {
    let scratch = Scratch::new();
    let mut child = Server::start(&scratch.log());
    assert_eq!(child.line(), "RECOVERED 0 0");
    for offset in 0..100 {
        assert_eq!(child.command(&format!("APPEND {offset} 0 {}", hex(offset))),
            format!("SYNCED {offset}"));
    }
    assert_eq!(child.command("WATERMARK"), "NEXT 100");
    assert_eq!(child.command("READ 99"), format!("BATCH {}", hex(99)));
    child.child.kill().unwrap(); child.child.wait().unwrap();
    drop(child);
    let mut reopened = Server::start(&scratch.log());
    assert_eq!(reopened.line(), "RECOVERED 100 0");
    assert_eq!(reopened.command("READ 0"), format!("BATCH {}", hex(0)));
    assert_eq!(reopened.command("READ 100"), "END");
    assert_eq!(reopened.command(&format!("APPEND 100 0 {}", hex(100))), "SYNCED 100");
    assert_eq!(reopened.command("WATERMARK"), "NEXT 101");
}
#[test]
fn os_lock_blocks_second_process_and_releases_after_kill() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    let mut contender = Server::start(&scratch.log());
    assert_eq!(contender.line(), ""); // nonzero startup, no RECOVERED
    assert!(!contender.child.wait().unwrap().success());
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    let mut replacement = Server::start(&scratch.log());
    assert_eq!(replacement.line(), "RECOVERED 0 0");
}
#[test]
fn complete_checksum_corruption_refuses_startup() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    drop(owner);
    let entry = scratch.log().join("00000000000000000000.log");
    let mut bytes = fs::read(&entry).unwrap();
    bytes[32 + 19] ^= 0x40;
    fs::write(&entry, &bytes).unwrap();
    let mut corrupt = Server::start(&scratch.log());
    assert_eq!(corrupt.line(), "");
    assert!(!corrupt.child.wait().unwrap().success());
    assert_eq!(fs::read(entry).unwrap(), bytes);
}
#[test]
fn fsync_acknowledged_truncated_tail_refuses_ready_and_preserves_corruption() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
    assert_eq!(owner.command(&format!("APPEND 1 0 {}", hex(1))), "SYNCED 1");
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    drop(owner);
    let path = scratch.log().join("00000000000000000000.log");
    let bytes = fs::read(&path).unwrap();
    let damaged = &bytes[..bytes.len() - 11];
    fs::write(&path, damaged).unwrap();
    let mut attempted_restart = Server::start(&scratch.log());
    assert_eq!(attempted_restart.line(), "", "must not announce RECOVERED on ack data loss");
    assert!(!attempted_restart.child.wait().unwrap().success());
    assert_eq!(fs::read(&path).unwrap(), damaged, "must preserve damaged segment for review");
}
#[test]
fn failed_ack_ledger_sync_must_not_emit_synced_or_allow_more_appends() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    // Simulates a corrupted or replaced checkpoint, independently of disk
    // permissions (which may be bypassed by privileged CI runners).
    let ledger = scratch.log().join(".acked");
    fs::remove_file(&ledger).unwrap();
    fs::create_dir(&ledger).unwrap();
    assert_eq!(owner.command(&format!("APPEND 0 0 {}", hex(0))), "",
        "a failed acknowledgment barrier must never produce SYNCED");
    assert!(!owner.child.wait().unwrap().success());
    drop(owner);
    let mut restarted = Server::start(&scratch.log());
    assert_eq!(restarted.line(), "", "corrupt ledger must block READY");
    assert!(!restarted.child.wait().unwrap().success());
}
#[test]
fn a_partially_written_tail_is_truncated_to_last_valid_ack() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    drop(owner);
    let entry = scratch.log().join("00000000000000000000.log");
    let before = fs::metadata(&entry).unwrap().len();
    OpenOptions::new().append(true).open(&entry).unwrap().write_all(b"ATK3\x01").unwrap();
    let mut recovered = Server::start(&scratch.log());
    assert_eq!(recovered.line(), "RECOVERED 1 0");
    assert_eq!(recovered.command("READ 0"), format!("BATCH {}", hex(0)));
    assert_eq!(fs::metadata(entry).unwrap().len(), before);
}
#[cfg(unix)]
#[test]
fn symlinked_writer_lock_is_denied_without_touching_target() {
    use std::os::unix::fs::symlink;
    let scratch = Scratch::new();
    let target = scratch.0.join("protected-data");
    fs::write(&target, b"KEEP").unwrap();
    symlink(&target, scratch.0.join("partition.writer.lock")).unwrap();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "");
    assert!(!server.child.wait().unwrap().success());
    assert_eq!(fs::read(target).unwrap(), b"KEEP");
}
#[test]
fn malformed_request_never_yields_synced_receipt() {
    let scratch = Scratch::new();
    let mut child = Server::start(&scratch.log());
    assert_eq!(child.line(), "RECOVERED 0 0");
    assert_eq!(child.command("APPEND 0 0 invalidhex"), "");
    assert!(!child.child.wait().unwrap().success());
}
