//! M6: genuine Linux kernel ENOSPC on an isolated, capacity-limited tmpfs.
//! Requires `--features m6-enospc` and ATK3_M6_MOUNT_ROOT, provided only
//! after CI mounts an 8MiB private tmpfs. Never fill the runner's root FS.
//! Rust uses actual unmodified production ATK3 disk binary, no fault knobs.
#![cfg(all(target_os = "linux", feature = "m6-enospc"))]

use atto_kafka_wire_oracle::durable::{Ack, Config, Log};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");
const ENOSPC: i32 = 28;
const PAGE: usize = 4096;
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

fn mount_root() -> PathBuf {
    let path = PathBuf::from(std::env::var_os("ATK3_M6_MOUNT_ROOT")
        .expect("M6 must run on a mounted, private, capacity-limited tmpfs"));
    assert!(path.is_absolute() && path != Path::new("/"),
            "never exhaust the runner's root filesystem");
    let metadata = fs::symlink_metadata(&path).unwrap();
    assert!(metadata.is_dir() && !metadata.file_type().is_symlink());
    let check = Command::new("findmnt")
        .args(["-n", "--mountpoint"]).arg(&path).args(["-o", "FSTYPE,SIZE"])
        .output().expect("findmnt is required");
    assert!(check.status.success(), "M6 path must be its own mountpoint");
    let result = String::from_utf8(check.stdout).unwrap();
    let mut words = result.split_whitespace();
    assert_eq!(words.next(), Some("tmpfs"), "M6 requires private tmpfs");
    let limit = words.next().unwrap_or("");
    assert!(limit == "8M" || limit == "8.0M" || limit == "8192K",
            "M6 must mount exactly 8MiB, not an arbitrary filesystem: {result:?}");
    path
}
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = mount_root().join(format!("m6-{}-{}",
            std::process::id(), NEXT_ID.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn partition(&self) -> PathBuf { self.0.join("partition") }
    fn fill(&self) -> PathBuf { self.0.join("filler") }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }

fn record(offset: u64) -> Vec<u8> {
    let text: Vec<u8> = GOLDEN.bytes().filter(|x| !x.is_ascii_whitespace()).collect();
    let mut out: Vec<u8> = text.chunks_exact(2).map(|p|
        u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap()).collect();
    out[..8].copy_from_slice(&offset.to_be_bytes());
    out
}
fn hex(offset: u64) -> String {
    record(offset).iter().map(|b| format!("{b:02x}")).collect()
}
struct Server {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Server {
    fn start(path: &Path) -> Self {
        let mut child = Command::new(BIN)
            .arg("--data-dir").arg(path)
            .stdin(Stdio::piped()).stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env_remove("ATTO_KAFKA_TEST_FAULT")
            .env_remove("ATTO_KAFKA_TEST_GATE_DIR")
            .spawn().expect("start production Rust disk process");
        Self { input: child.stdin.take().unwrap(),
               output: BufReader::new(child.stdout.take().unwrap()), child }
    }
    fn line(&mut self) -> String {
        let mut s = String::new();
        self.output.read_line(&mut s).unwrap();
        s.trim_end().to_owned()
    }
    fn request(&mut self, message: &str) -> String {
        writeln!(self.input, "{message}").unwrap();
        self.input.flush().unwrap();
        self.line()
    }
    fn failure(mut self) -> String {
        assert!(!self.child.wait().unwrap().success(),
                "actual kernel ENOSPC must cause a nonzero worker exit");
        let mut err = String::new();
        self.child.stderr.take().unwrap().read_to_string(&mut err).unwrap();
        assert!(err.contains("No space left on device") || err.contains("os error 28"),
                "expected kernel ENOSPC=28, not simulated error: {err}");
        err
    }
}
impl Drop for Server {
    fn drop(&mut self) { let _ = self.child.kill(); let _ = self.child.wait(); }
}

/// Exhausts ONLY the private 8MiB tmpfs; no process-wide resource controls,
/// no writes to /dev/shm root, and no fault-injected application exceptions.
fn exhaust_private_tmpfs(path: &Path) -> File {
    let mut filler = OpenOptions::new().create_new(true).write(true).open(path).unwrap();
    let page = [0xa5u8; PAGE];
    let mut allocated = 0usize;
    loop {
        assert!(allocated <= 9 * 1024 * 1024,
                "test stopped before risking an unexpected, unbounded filesystem");
        match filler.write(&page) {
            Ok(0) => panic!("zero-length fill without ENOSPC"),
            Ok(n) => allocated += n,
            Err(e) if e.raw_os_error() == Some(ENOSPC) => {
                println!("M6_REAL_KERNEL_ENOSPC_FILL=PASS bytes={allocated} errno=28");
                break;
            }
            Err(e) => panic!("unexpected fill failure: {e:?}"),
        }
    }
    filler
}

#[test]
fn actual_kernel_enospc_refuses_epoch_activation_and_never_reuses_epoch() {
    let test = Scratch::new();
    let mut disk = Server::start(&test.partition());
    assert_eq!(disk.line(), "RECOVERED 0 0");
    let filler = exhaust_private_tmpfs(&test.fill());
    assert_eq!(disk.request("ACTIVATE 1"), "",
               "kernel ENOSPC on EPC1 journal must not send ACTIVE");
    disk.failure();
    drop(filler);
    fs::remove_file(test.fill()).unwrap();
    assert!(fs::read(test.0.join("partition.writer.lock")).unwrap().is_empty(),
            "no completed epoch journal entry allowed");
    let mut recovered = Server::start(&test.partition());
    assert_eq!(recovered.line(), "RECOVERED 0 0");
    assert_eq!(recovered.request("ACTIVATE 1"), "ACTIVE 1");
    assert_eq!(recovered.request("WATERMARK 1"), "NEXT 0 1");
    println!("M6_REAL_ENOSPC_EPOCH_JOURNAL=EXECUTED_PASS");
}

#[test]
fn actual_kernel_enospc_torn_payload_never_acknowledged_or_silently_truncated() {
    let test = Scratch::new();
    let mut disk = Server::start(&test.partition());
    assert_eq!(disk.line(), "RECOVERED 0 0");
    assert_eq!(disk.request("ACTIVATE 1"), "ACTIVE 1");
    let entry_size = 32 + record(0).len();
    // Arrange an acknowledged offset immediately before a 4KiB page
    // boundary so the NEXT append must require a new tmpfs physical page.
    let previous = (1usize..100).find(|n| {
        let spare = PAGE - ((n * entry_size) % PAGE);
        spare > 32 && spare < entry_size
    }).expect("must find a crossing with partial payload");
    for i in 0..previous {
        assert_eq!(disk.request(&format!("APPEND {i} 1 {}",hex(i as u64))),
                   format!("SYNCED {i} 1"), "baseline must be acknowledged");
    }
    assert_eq!(disk.request("WATERMARK 1"), format!("NEXT {previous} 1"));
    let file = test.partition().join("00000000000000000000.log");
    let acknowledged = fs::read(&file).unwrap();
    assert_eq!(acknowledged.len(), previous * entry_size);

    let filler = exhaust_private_tmpfs(&test.fill());
    assert_eq!(disk.request(&format!("APPEND {previous} 1 {}", hex(previous as u64))), "",
               "ENOSPC cannot emit SYNCED for the uncertain physical record");
    disk.failure();
    drop(filler);
    fs::remove_file(test.fill()).unwrap();

    let torn = fs::read(&file).unwrap();
    assert!(torn.starts_with(&acknowledged),
            "the previously fsynced acknowledged prefix must be unchanged");
    assert!(torn.len() > acknowledged.len() && torn.len() < acknowledged.len()+entry_size,
            "real kernel ENOSPC must cause a partial payload, not merely index failure");
    let mut recovery = Server::start(&test.partition());
    assert_eq!(recovery.line(), "", "no RECOVERED for uncertain torn bytes");
    assert!(!recovery.child.wait().unwrap().success(),
            "fail closed rather than invent a new actor watermark");
    assert_eq!(fs::read(&file).unwrap(), torn, "no silent recovery truncation");
    println!("M6_REAL_ENOSPC_TORN_PAYLOAD=EXECUTED_PASS acked={previous} torn_extra={}",
             torn.len() - acknowledged.len());
}

#[test]
fn actual_kernel_enospc_on_segment_rotation_preserves_prior_fsynced_records() {
    let test = Scratch::new();
    // Exactly ONE record fits per segment. The next actor append is
    // guaranteed to hit rotate(), rather than reusing spare room.
    let step = (32 + record(0).len()) as u64;
    let cfg = Config { max_batch_bytes: record(0).len(), max_segment_bytes: step,
        max_total_bytes: 32*1024, max_segments: 128 };
    let mut log = Log::open(test.partition(), cfg).unwrap();
    log.activate_epoch(1).unwrap();
    assert!(log.append(0, 1, &record(0), Ack::Fsync).unwrap().fsynced);
    let first = fs::read(test.partition().join("00000000000000000000.log")).unwrap();
    let filler = exhaust_private_tmpfs(&test.fill());
    let result = log.append(1, 1, &record(1), Ack::Fsync);
    let err = result.expect_err("new segment must fail when kernel filesystem is full");
    assert_eq!(err.raw_os_error(), Some(ENOSPC), "must be real kernel ENOSPC: {err}");
    assert_eq!(log.next_offset(), 1, "never advance physical witness on error");
    drop(log);
    drop(filler);
    fs::remove_file(test.fill()).unwrap();
    assert_eq!(fs::read(test.partition().join("00000000000000000000.log")).unwrap(), first,
               "previously acknowledged bytes must survive a rotation failure");
    // A failed rotation may leave a zero-length final segment. On restart
    // either the original offset is recoverable or startup must fail closed.
    match Log::open(test.partition(), cfg) {
        Ok(recovered) => {
            assert_eq!(recovered.next_offset(), 1);
            assert_eq!(recovered.read_from(0, 1, 4096).unwrap(),vec![record(0)]);
        }
        Err(e) => {
            println!("M6_ROTATION_FAIL_CLOSED=YES cause={e}");
        }
    }
    println!("M6_REAL_ENOSPC_ROTATION=EXECUTED_PASS");
}
