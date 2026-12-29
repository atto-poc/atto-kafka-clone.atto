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
    assert_eq!(child.command("ACTIVATE 1"), "ACTIVE 1");
    for offset in 0..100 {
        assert_eq!(child.command(&format!("APPEND {offset} 1 {}", hex(offset))),
            format!("SYNCED {offset} 1"));
    }
    assert_eq!(child.command("WATERMARK 1"), "NEXT 100 1");
    assert_eq!(child.command("READ 99 1"), format!("BATCH 1 {}", hex(99)));
    child.child.kill().unwrap(); child.child.wait().unwrap();
    drop(child);
    let mut reopened = Server::start(&scratch.log());
    assert_eq!(reopened.line(), "RECOVERED 100 1");
    assert_eq!(reopened.command("ACTIVATE 2"), "ACTIVE 2");
    assert_eq!(reopened.command("READ 0 2"), format!("BATCH 2 {}", hex(0)));
    assert_eq!(reopened.command("READ 100 2"), "END 2");
    assert_eq!(reopened.command(&format!("APPEND 100 2 {}", hex(100))), "SYNCED 100 2");
    assert_eq!(reopened.command("WATERMARK 2"), "NEXT 101 2");
}
#[test]
fn os_lock_blocks_second_process_and_releases_after_kill() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    let mut contender = Server::start(&scratch.log());
    assert_eq!(contender.line(), ""); // nonzero startup, no RECOVERED
    assert!(!contender.child.wait().unwrap().success());
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    let mut replacement = Server::start(&scratch.log());
    assert_eq!(replacement.line(), "RECOVERED 0 1");
    assert_eq!(replacement.command("ACTIVATE 2"), "ACTIVE 2");
}
#[test]
fn complete_checksum_corruption_refuses_startup() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(owner.command(&format!("APPEND 0 1 {}", hex(0))), "SYNCED 0 1");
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
fn a_partially_written_tail_refuses_restart_and_is_preserved() {

fn fsync_acknowledged_truncated_tail_refuses_ready_and_preserves_corruption() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(owner.command(&format!("APPEND 0 1 {}", hex(0))), "SYNCED 0 1");
    assert_eq!(owner.command(&format!("APPEND 1 1 {}", hex(1))), "SYNCED 1 1");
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
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    // Simulates a corrupted or replaced checkpoint, independently of disk
    // permissions (which may be bypassed by privileged CI runners).
    let ledger = scratch.log().join(".acked");
    fs::remove_file(&ledger).unwrap();
    fs::create_dir(&ledger).unwrap();
    assert_eq!(owner.command(&format!("APPEND 0 1 {}", hex(0))), "",
        "a failed acknowledgment barrier must never produce SYNCED");
    assert!(!owner.child.wait().unwrap().success());
    drop(owner);
    let mut restarted = Server::start(&scratch.log());
    assert_eq!(restarted.line(), "", "corrupt ledger must block READY");
    assert!(!restarted.child.wait().unwrap().success());
}

    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(owner.command(&format!("APPEND 0 1 {}", hex(0))), "SYNCED 0 1");
    owner.child.kill().unwrap(); owner.child.wait().unwrap();
    drop(owner);
    let entry = scratch.log().join("00000000000000000000.log");
    let before = fs::metadata(&entry).unwrap().len();
    OpenOptions::new().append(true).open(&entry).unwrap().write_all(b"ATK3\x01").unwrap();
    let uncertain = fs::read(&entry).unwrap();
    assert_eq!(uncertain.len() as u64, before + 5);
    let mut recovered = Server::start(&scratch.log());
    assert_eq!(recovered.line(), "", "no RECOVERED receipt on torn tail");
    assert!(!recovered.child.wait().unwrap().success());
    assert_eq!(fs::read(entry).unwrap(), uncertain, "no silent truncation");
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
    assert_eq!(child.command("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(child.command("APPEND 0 1 invalidhex"), "");
    assert!(!child.child.wait().unwrap().success());
}

#[test]
fn no_physical_ops_without_supervisor_activation() {
    let scratch = Scratch::new();
    let mut child = Server::start(&scratch.log());
    assert_eq!(child.line(), "RECOVERED 0 0");
    assert_eq!(child.command(&format!("APPEND 0 0 {}", hex(0))), "");
    assert!(!child.child.wait().unwrap().success(), "unactivated writer must fail closed");
    let mut replacement = Server::start(&scratch.log());
    assert_eq!(replacement.line(), "RECOVERED 0 0");
    assert_eq!(replacement.command("ACTIVATE 2"), "");
    assert!(!replacement.child.wait().unwrap().success(), "cannot skip epoch 1");
    let mut valid = Server::start(&scratch.log());
    assert_eq!(valid.line(), "RECOVERED 0 0");
    assert_eq!(valid.command("ACTIVATE 1"), "ACTIVE 1");
}

#[test]
fn stale_generation_rejected_after_restart_without_consuming_offset() {
    let scratch = Scratch::new();
    let mut old = Server::start(&scratch.log());
    assert_eq!(old.line(), "RECOVERED 0 0");
    assert_eq!(old.command("ACTIVATE 1"), "ACTIVE 1");
    old.child.kill().unwrap(); old.child.wait().unwrap(); drop(old);

    let mut current = Server::start(&scratch.log());
    assert_eq!(current.line(), "RECOVERED 0 1");
    assert_eq!(current.command("ACTIVATE 2"), "ACTIVE 2");
    assert_eq!(current.command(&format!("APPEND 0 1 {}", hex(0))), "");
    assert!(!current.child.wait().unwrap().success(), "stale append must not ACK");
    drop(current);

    let mut recovery = Server::start(&scratch.log());
    assert_eq!(recovery.line(), "RECOVERED 0 2");
    assert_eq!(recovery.command("ACTIVATE 3"), "ACTIVE 3");
    assert_eq!(recovery.command(&format!("APPEND 0 3 {}", hex(0))), "SYNCED 0 3");
    assert_eq!(recovery.command("WATERMARK 3"), "NEXT 1 3");
    assert_eq!(recovery.command("READ 0 3"), format!("BATCH 3 {}", hex(0)));
}

#[test]
fn no_stale_fetch_or_watermark_after_activation() {
    let scratch = Scratch::new();
    let mut owner = Server::start(&scratch.log());
    assert_eq!(owner.line(), "RECOVERED 0 0");
    assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(owner.command("WATERMARK 0"), "");
    assert!(!owner.child.wait().unwrap().success());
    let mut next = Server::start(&scratch.log());
    assert_eq!(next.line(), "RECOVERED 0 1");
    assert_eq!(next.command("ACTIVATE 2"), "ACTIVE 2");
    assert_eq!(next.command("READ 0 1"), "");
    assert!(!next.child.wait().unwrap().success());
}

#[test]
fn torn_or_corrupt_supervisor_epoch_journal_fails_closed() {
    for corrupt in [false, true] {
        let scratch = Scratch::new();
        let mut owner = Server::start(&scratch.log());
        assert_eq!(owner.line(), "RECOVERED 0 0");
        assert_eq!(owner.command("ACTIVATE 1"), "ACTIVE 1");
        owner.child.kill().unwrap(); owner.child.wait().unwrap();
        drop(owner);
        let journal = scratch.0.join("partition.writer.lock");
        let mut bytes = fs::read(&journal).unwrap();
        assert_eq!(bytes.len(), 16);
        if corrupt { bytes[12] ^= 0x3f; }
        else { bytes.extend_from_slice(b"X"); }
        fs::write(&journal, &bytes).unwrap();
        let mut rejected = Server::start(&scratch.log());
        assert_eq!(rejected.line(), "", "journal damage must deny RECOVERED");
        assert!(!rejected.child.wait().unwrap().success());
        assert_eq!(fs::read(journal).unwrap(), bytes, "no silent epoch journal repair");
    }
}
