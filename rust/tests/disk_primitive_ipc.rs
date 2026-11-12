//! End-to-end HOST-ONLY test of the Rust disk primitive and OS writer lease.
//! Uses real child processes, pipe EOF, forced termination and real files.
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
static SERIAL: AtomicUsize = AtomicUsize::new(0);
static ACTIVATIONS: AtomicUsize = AtomicUsize::new(1);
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
struct Server {
    child: Child, input: BufWriter<ChildStdin>,
    output: BufReader<ChildStdout>, token: String, generation: u64,
}
impl Server {
    fn start(root: &Path) -> Self { Self::start_with_fault(root, None) }
    fn start_with_fault(root: &Path, fault: Option<&str>) -> Self {
        let mut command = Command::new(BIN);
        command.arg("--data-dir").arg(root);
        if let Some(point) = fault { command.env("ATTO_KAFKA_TEST_FAULT", point); }
        let mut child = command
            .stdin(Stdio::piped()).stdout(Stdio::piped())
            .stderr(Stdio::inherit()).spawn().unwrap();
        let input = BufWriter::new(child.stdin.take().unwrap());
        let output = BufReader::new(child.stdout.take().unwrap());
        let token = format!("{:032x}", ACTIVATIONS.fetch_add(1, Ordering::Relaxed));
        Self { child, input, output, token, generation: 0 }
    }
    fn line(&mut self) -> String {
        let mut s = String::new();
        self.output.read_line(&mut s).unwrap();
        let greeting = s.trim_end().to_owned();
        if greeting.starts_with("RECOVERED ") {
            writeln!(self.input, "FENCE {}", self.token).unwrap();
            self.input.flush().unwrap();
            let mut reply = String::new();
            self.output.read_line(&mut reply).unwrap();
            let receipt = reply.trim_end();
            let prefix = format!("FENCED {} ", self.token);
            assert!(receipt.starts_with(&prefix), "missing durable FENCED epoch: {receipt}");
            self.generation = receipt[prefix.len()..].parse::<u64>().unwrap();
            assert!(self.generation > 0);
        }
        greeting
    }
    fn raw_command(&mut self, text: &str) -> String {
        writeln!(self.input, "{text}").unwrap();
        self.input.flush().unwrap();
        self.line()
    }
    fn read_range(&mut self, from: u64, count: usize, budget: usize) -> Vec<String> {
        writeln!(self.input, "READ_RANGE {} {from} {count} {budget}", self.token).unwrap();
        self.input.flush().unwrap();
        let head = self.line();
        let actual: usize = head.strip_prefix(&format!("RANGE {} ", self.token))
            .expect("fenced range header").parse().unwrap();
        assert!(actual <= count);
        let mut batches = Vec::new();
        for _ in 0..actual {
            let line = self.line();
            batches.push(line.strip_prefix(&format!("BATCH {} ", self.token))
                .expect("fenced batch").to_owned());
        }
        assert_eq!(self.line(), format!("END_RANGE {}", self.token));
        batches
    }
    fn read_range_binary(&mut self, from: u64, count: usize, budget: usize) -> Vec<String> {
        writeln!(self.input, "READ_RANGE_BIN {} {from} {count} {budget}", self.token).unwrap();
        self.input.flush().unwrap();
        let head = self.line();
        let actual: usize = head.strip_prefix(&format!("RANGE_BIN {} ", self.token))
            .expect("fenced binary header").parse().unwrap();
        assert!(actual <= count);
        let mut result = Vec::new();
        let mut used = 0usize;
        for _ in 0..actual {
            let mut prefix = [0u8; 4];
            self.output.read_exact(&mut prefix).unwrap();
            let n = u32::from_be_bytes(prefix) as usize;
            assert!((61..=65536).contains(&n));
            used += n;
            assert!(used <= budget);
            let mut payload = vec![0u8; n];
            self.output.read_exact(&mut payload).unwrap();
            // Same fixed-table hex reconstruction as the production Rust
            // test oracle. Do not use format! per byte: that benchmarks the
            // test harness's formatting allocations, not IPC throughput.
            const DIGITS: &[u8; 16] = b"0123456789abcdef";
            let mut hex = String::with_capacity(2 * n);
            for byte in payload {
                hex.push(DIGITS[(byte >> 4) as usize] as char);
                hex.push(DIGITS[(byte & 15) as usize] as char);
            }
            result.push(hex);
        }
        assert_eq!(self.line(), format!("END_RANGE_BIN {}", self.token));
        result
    }
    fn command(&mut self, text: &str) -> String {
        let transformed = if let Some(rest) = text.strip_prefix("APPEND ") {
            let parts: Vec<&str> = rest.splitn(3, ' ').collect();
            assert_eq!(parts.len(), 3);
            format!("APPEND {} {} {} {}", self.token, parts[0], self.generation, parts[2])
        } else if let Some(rest) = text.strip_prefix("READ ") {
            format!("READ {} {}", self.token, rest)
        } else if text == "WATERMARK" {
            format!("WATERMARK {}", self.token)
        } else { text.to_owned() };
        let reply = self.raw_command(&transformed);
        if let Some(offset) = reply.strip_prefix(&format!("SYNCED {} {} ", self.token, self.generation)) {
            format!("SYNCED {offset}")
        } else if let Some(data) = reply.strip_prefix(&format!("BATCH {} ", self.token)) {
            format!("BATCH {data}")
        } else if let Some(next) = reply.strip_prefix(&format!("NEXT {} ", self.token)) {
            format!("NEXT {next}")
        } else { reply }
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
    assert_eq!(reopened.line(), "RECOVERED 100 1");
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
    assert_eq!(recovered.line(), "RECOVERED 1 1");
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
fn stale_activation_token_cannot_append_or_return_fsync_receipt() {
    let scratch = Scratch::new();
    let mut old = Server::start(&scratch.log());
    assert_eq!(old.line(), "RECOVERED 0 0");
    let prior_token = old.token.clone();
    assert_eq!(old.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
    old.child.kill().unwrap();
    old.child.wait().unwrap();
    drop(old);

    let mut current = Server::start(&scratch.log());
    assert_eq!(current.line(), "RECOVERED 1 1");
    assert_ne!(prior_token, current.token);
    assert_eq!(current.raw_command(&format!("APPEND {} 1 0 {}", prior_token, hex(1))), "");
    assert!(!current.child.wait().unwrap().success());
    drop(current);
    let mut recovered = Server::start(&scratch.log());
    assert_eq!(recovered.line(), "RECOVERED 1 1");
    assert_eq!(recovered.command(&format!("APPEND 1 0 {}", hex(1))), "SYNCED 1");
}
#[test]
fn stale_session_read_and_watermark_are_fail_closed() {
    let scratch = Scratch::new();
    let mut child = Server::start(&scratch.log());
    assert_eq!(child.line(), "RECOVERED 0 0");
    assert_eq!(child.raw_command("WATERMARK ffffffffffffffffffffffffffffffff"), "");
    assert!(!child.child.wait().unwrap().success());
}
#[test]
fn injected_barrier_failures_never_emit_synced_and_recover_contiguous_log() {
    // Debug-only test hooks in the Rust binary exercise precise failure
    // windows; they do not simulate actual SSD/controller power loss.
    for fault in ["after_segment_sync", "before_ack_checkpoint", "after_ack_checkpoint"] {
        let scratch = Scratch::new();
        let mut failing = Server::start_with_fault(&scratch.log(), Some(fault));
        assert_eq!(failing.line(), "RECOVERED 0 0");
        assert_eq!(failing.command(&format!("APPEND 0 0 {}", hex(0))), "",
            "never report SYNCED after injected barrier failure");
        assert!(!failing.child.wait().unwrap().success());
        drop(failing);
        let checkpoint_size = fs::metadata(scratch.log().join(".acked")).unwrap().len();
        assert_eq!(checkpoint_size, if fault == "after_ack_checkpoint" { 24 } else { 0 },
            "checkpoint must reflect the injected barrier");
        let mut resumed = Server::start(&scratch.log());
        assert_eq!(resumed.line(), "RECOVERED 1 1");
        assert_eq!(resumed.command("READ 0"), format!("BATCH {}", hex(0)));
        assert_eq!(resumed.command(&format!("APPEND 1 0 {}", hex(1))), "SYNCED 1");
    }
}
#[test]
fn duplicate_activation_bind_fails_before_any_append() {
    let scratch = Scratch::new();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "RECOVERED 0 0");
    let repeated = server.token.clone();
    assert_eq!(server.raw_command(&format!("FENCE {repeated}")), "");
    assert!(!server.child.wait().unwrap().success());
    drop(server);
    let mut fresh = Server::start(&scratch.log());
    assert_eq!(fresh.line(), "RECOVERED 0 0");
    assert_eq!(fresh.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
}
#[test]
fn supervisor_generation_advances_across_empty_restart_before_any_append() {
    let scratch = Scratch::new();
    let mut first = Server::start(&scratch.log());
    assert_eq!(first.line(), "RECOVERED 0 0");
    assert_eq!(first.generation, 1);
    first.child.kill().unwrap(); first.child.wait().unwrap();
    drop(first);
    let mut second = Server::start(&scratch.log());
    assert_eq!(second.line(), "RECOVERED 0 0");
    assert_eq!(second.generation, 2);
    second.child.kill().unwrap(); second.child.wait().unwrap();
    drop(second);
    let mut third = Server::start(&scratch.log());
    assert_eq!(third.line(), "RECOVERED 0 0");
    assert_eq!(third.generation, 3);
    assert_eq!(third.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
}
#[test]
fn stale_generation_is_rejected_even_with_current_session_token() {
    let scratch = Scratch::new();
    let mut first = Server::start(&scratch.log());
    assert_eq!(first.line(), "RECOVERED 0 0");
    assert_eq!(first.generation, 1);
    first.child.kill().unwrap(); first.child.wait().unwrap();
    drop(first);
    let mut current = Server::start(&scratch.log());
    assert_eq!(current.line(), "RECOVERED 0 0");
    assert_eq!(current.generation, 2);
    let stale = format!("APPEND {} 0 1 {}", current.token, hex(0));
    assert_eq!(current.raw_command(&stale), "", "stale epoch must have no SYNCED");
    assert!(!current.child.wait().unwrap().success());
    drop(current);
    let mut replacement = Server::start(&scratch.log());
    assert_eq!(replacement.line(), "RECOVERED 0 0");
    assert_eq!(replacement.generation, 3);
    assert_eq!(replacement.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
}
#[test]
fn lost_epoch_after_zero_record_activation_does_not_restart_at_generation_one() {
    let scratch = Scratch::new();
    let mut original = Server::start(&scratch.log());
    assert_eq!(original.line(), "RECOVERED 0 0");
    assert_eq!(original.generation, 1);
    original.child.kill().unwrap(); original.child.wait().unwrap();
    drop(original);
    let ledger = scratch.log().join(".supervisor_epoch");
    assert_eq!(fs::metadata(&ledger).unwrap().len(), 32);
    fs::remove_file(&ledger).unwrap();
    let mut replacement = Server::start(&scratch.log());
    assert_eq!(replacement.line(), "",
        "initialized partition missing an epoch must not announce RECOVERED");
    assert!(!replacement.child.wait().unwrap().success());
    assert!(!ledger.exists(), "do not silently reconstruct missing ledger");
}
#[test]
fn corrupt_torn_or_missing_supervisor_epoch_ledger_refuses_ready() {
    for state in ["corrupt", "torn", "missing"] {
        let scratch = Scratch::new();
        let mut owner = Server::start(&scratch.log());
        assert_eq!(owner.line(), "RECOVERED 0 0");
        assert_eq!(owner.command(&format!("APPEND 0 0 {}", hex(0))), "SYNCED 0");
        owner.child.kill().unwrap(); owner.child.wait().unwrap();
        drop(owner);
        let ledger = scratch.log().join(".supervisor_epoch");
        let bytes = fs::read(&ledger).unwrap();
        assert_eq!(bytes.len(), 32);
        match state {
            "corrupt" => {
                let mut altered = bytes.clone(); altered[7] ^= 0x40;
                fs::write(&ledger, &altered).unwrap();
            }
            "torn" => { fs::write(&ledger, &bytes[..13]).unwrap(); }
            "missing" => { fs::remove_file(&ledger).unwrap(); }
            _ => unreachable!(),
        }
        let mut failed = Server::start(&scratch.log());
        assert_eq!(failed.line(), "", "corrupted epoch ledger must reject RECOVERED/READY");
        assert!(!failed.child.wait().unwrap().success());
    }
}
#[test]
fn runtime_issued_fence_rejects_stale_expected_generation_without_admission() {
    let scratch = Scratch::new();
    let mut child = Command::new(BIN).arg("--data-dir").arg(scratch.log())
        .stdin(Stdio::piped()).stdout(Stdio::piped())
        .stderr(Stdio::inherit()).spawn().unwrap();
    let mut input = BufWriter::new(child.stdin.take().unwrap());
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), "RECOVERED 0 0");
    writeln!(input, "EPOCH").unwrap(); input.flush().unwrap();
    line.clear(); output.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), "EPOCH 0");
    let token = "abcdef0123456789abcdef0123456789";
    writeln!(input, "FENCE {token} 1").unwrap(); input.flush().unwrap();
    line.clear(); output.read_line(&mut line).unwrap();
    assert_eq!(line, "", "stale generation compare must never return FENCED");
    assert!(!child.wait().unwrap().success());
    drop(input); drop(output);
    let mut new_process = Command::new(BIN).arg("--data-dir").arg(scratch.log())
        .stdin(Stdio::piped()).stdout(Stdio::piped())
        .stderr(Stdio::inherit()).spawn().unwrap();
    let mut input = BufWriter::new(new_process.stdin.take().unwrap());
    let mut output = BufReader::new(new_process.stdout.take().unwrap());
    line.clear(); output.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), "RECOVERED 0 0");
    writeln!(input, "EPOCH").unwrap(); input.flush().unwrap();
    line.clear(); output.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), "EPOCH 0", "failed compare must not advance epoch");
    writeln!(input, "FENCE {token} 0").unwrap(); input.flush().unwrap();
    line.clear(); output.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), format!("FENCED {token} 1"));
    new_process.kill().unwrap(); new_process.wait().unwrap();
}
#[test]
fn malformed_request_never_yields_synced_receipt() {
    let scratch = Scratch::new();
    let mut child = Server::start(&scratch.log());
    assert_eq!(child.line(), "RECOVERED 0 0");
    assert_eq!(child.command("APPEND 0 0 invalidhex"), "");
    assert!(!child.child.wait().unwrap().success());
}

#[test]
fn fenced_range_matches_individual_records_and_budget_across_restart() {
    let scratch = Scratch::new();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "RECOVERED 0 0");
    for offset in 0..8 {
        assert_eq!(server.command(&format!("APPEND {offset} 0 {}", hex(offset))),
            format!("SYNCED {offset}"));
    }
    let one_size = hex(0).len() / 2;
    let expected: Vec<String> = (0..8).map(hex).collect();
    assert_eq!(server.read_range(0, 8, one_size * 8), expected);
    assert_eq!(server.read_range_binary(0, 8, one_size * 8), expected);
    assert_eq!(server.read_range(2, 3, one_size * 3), expected[2..5]);
    assert_eq!(server.read_range_binary(2, 3, one_size * 3), expected[2..5]);
    assert_eq!(server.read_range(2, 8, one_size * 2), expected[2..4]);
    assert_eq!(server.read_range_binary(2, 8, one_size * 2), expected[2..4]);
    assert!(server.read_range(0, 8, one_size - 1).is_empty());
    assert!(server.read_range_binary(0, 8, one_size - 1).is_empty());
    assert!(server.read_range(8, 8, one_size * 8).is_empty());
    assert!(server.read_range_binary(8, 8, one_size * 8).is_empty());
    server.child.kill().unwrap();
    server.child.wait().unwrap();
    drop(server);
    let mut resumed = Server::start(&scratch.log());
    assert_eq!(resumed.line(), "RECOVERED 8 1");
    assert_eq!(resumed.read_range(0, 8, one_size * 8), expected);
    assert_eq!(resumed.read_range_binary(0, 8, one_size * 8), expected);
}

#[test]
fn stale_or_oversized_range_is_rejected_before_records_escape() {
    let scratch = Scratch::new();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "RECOVERED 0 0");
    assert_eq!(server.raw_command(&format!(
        "READ_RANGE {} 0 129 65536", server.token)), "");
    assert!(!server.child.wait().unwrap().success());
    drop(server);

    let mut fresh = Server::start(&scratch.log());
    assert_eq!(fresh.line(), "RECOVERED 0 0");
    assert_eq!(fresh.raw_command(
        "READ_RANGE ffffffffffffffffffffffffffffffff 0 1 65536"), "");
    assert!(!fresh.child.wait().unwrap().success());
}

#[test]
fn stale_or_oversized_binary_range_fails_closed() {
    let scratch = Scratch::new();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "RECOVERED 0 0");
    assert_eq!(server.raw_command(&format!(
        "READ_RANGE_BIN {} 0 129 65536", server.token)), "");
    assert!(!server.child.wait().unwrap().success());
    drop(server);
    let mut fresh = Server::start(&scratch.log());
    assert_eq!(fresh.line(), "RECOVERED 0 0");
    assert_eq!(fresh.raw_command(
        "READ_RANGE_BIN ffffffffffffffffffffffffffffffff 0 1 65536"), "");
    assert!(!fresh.child.wait().unwrap().success());
}

#[test]
#[ignore = "opt-in host-only storage IPC microbenchmark; does not measure Atto execution"]
fn benchmark_single_record_vs_fenced_range_fetch() {
    use std::time::Instant;
    let scratch = Scratch::new();
    let mut server = Server::start(&scratch.log());
    assert_eq!(server.line(), "RECOVERED 0 0");
    const RECORDS: u64 = 128;
    const REPEATS: usize = 16;
    for offset in 0..RECORDS {
        assert_eq!(server.command(&format!("APPEND {offset} 0 {}", hex(offset))),
            format!("SYNCED {offset}"));
    }
    let expected: Vec<String> = (0..RECORDS).map(hex).collect();
    let budget = expected[0].len() / 2 * RECORDS as usize;
    let start_single = Instant::now();
    for _ in 0..REPEATS {
        for offset in 0..RECORDS {
            assert_eq!(server.command(&format!("READ {offset}")),
                format!("BATCH {}", expected[offset as usize]));
        }
    }
    let individual = start_single.elapsed();
    let start_range = Instant::now();
    for _ in 0..REPEATS {
        assert_eq!(server.read_range(0, RECORDS as usize, budget), expected);
    }
    let ranged = start_range.elapsed();
    let start_binary = Instant::now();
    for _ in 0..REPEATS {
        assert_eq!(server.read_range_binary(0, RECORDS as usize, budget), expected);
    }
    let binary = start_binary.elapsed();
    println!("HOST_ONLY_KAFKA_FETCH_IPC_BENCH records={RECORDS} repeats={REPEATS} single_read_ms={:.3} range_read_ms={:.3} speed_ratio={:.2} atto_guest=NOT_EXECUTED durability=PREPOPULATED",
        individual.as_secs_f64() * 1000.0, ranged.as_secs_f64() * 1000.0,
        individual.as_secs_f64() / ranged.as_secs_f64());
    println!("HOST_ONLY_KAFKA_FETCH_BYTES_BENCH records={RECORDS} repeats={REPEATS} hex_range_ms={:.3} binary_range_ms={:.3} speed_ratio={:.2} atto_guest=NOT_EXECUTED durability=PREPOPULATED",
        ranged.as_secs_f64() * 1000.0, binary.as_secs_f64() * 1000.0,
        ranged.as_secs_f64() / binary.as_secs_f64());
}
