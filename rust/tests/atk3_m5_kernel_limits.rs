//! Linux kernel RLIMIT_FSIZE syscall failures, real ATK3 worker processes.
//! No fake I/O errors, no Java doubles, no Python. Tests are x86_64 Linux only.
//! This is EFBIG/short-write evidence, not ENOSPC or power-cut evidence.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
static ID: AtomicU64 = AtomicU64::new(0);
const BIN: &str = env!("CARGO_BIN_EXE_kafka_disk_primitive");
const GOLDEN: &str = include_str!("../../fixtures/kafka_magic2_one_record.hex");

// Linux x86-64 ABI; used only from integration tests. No runtime dependency.
#[repr(C)]
struct RLimit { cur: u64, max: u64 }
const RLIMIT_FSIZE: i32 = 1;
const SIGXFSZ: i32 = 25;
const SIG_IGN: usize = 1;
unsafe extern "C" {
    fn prlimit(pid: i32, resource: i32, new: *const RLimit, old: *mut RLimit) -> i32;
    fn signal(signum: i32, handler: usize) -> usize;
}
fn set_fsize_limit(child: &Child, bytes: u64) {
    let value = RLimit { cur: bytes, max: bytes };
    assert_eq!(unsafe { prlimit(child.id() as i32, RLIMIT_FSIZE, &value,
                                 std::ptr::null_mut()) }, 0,
               "Linux must successfully enforce kernel RLIMIT_FSIZE");
}
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("atto-m5-kernel-{}-{}",
            std::process::id(), ID.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
    fn partition(&self) -> PathBuf { self.0.join("partition") }
}
impl Drop for Scratch { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }
fn record_hex(offset: u64) -> String {
    let original: Vec<u8> = GOLDEN.bytes().filter(|x| !x.is_ascii_whitespace()).collect();
    let mut buf: Vec<u8> = original.chunks_exact(2).map(|x|
        u8::from_str_radix(std::str::from_utf8(x).unwrap(), 16).unwrap()).collect();
    buf[..8].copy_from_slice(&offset.to_be_bytes());
    buf.into_iter().map(|x| format!("{x:02x}")).collect()
}
struct Server { child: Child, input: ChildStdin, output: BufReader<ChildStdout> }
impl Server {
    fn start(path: &Path) -> Self { Self::start_inner(path, false) }
    fn start_limited(path: &Path) -> Self { Self::start_inner(path, true) }
    fn start_inner(path: &Path, ignore_xfsz: bool) -> Self {
        let mut cmd = Command::new(BIN);
        cmd.arg("--data-dir").arg(path)
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        if ignore_xfsz {
            // In the child, ignore SIGXFSZ so a kernel EFBIG write error is
            // returned to Rust instead of killing it before diagnostics.
            unsafe {
                cmd.pre_exec(|| {
                    if signal(SIGXFSZ, SIG_IGN) == usize::MAX {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let mut child = cmd.spawn().unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self { child, input, output }
    }
    fn line(&mut self) -> String {
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        line.trim_end().to_owned()
    }
    fn request(&mut self, cmd: &str) -> String {
        writeln!(self.input, "{cmd}").unwrap();
        self.input.flush().unwrap();
        self.line()
    }
    fn failure(mut self) -> String {
        assert!(!self.child.wait().unwrap().success(), "must fail without success receipt");
        let mut stderr = String::new();
        self.child.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
        stderr
    }
}
impl Drop for Server {
    fn drop(&mut self) { let _ = self.child.kill(); let _ = self.child.wait(); }
}

#[test]
fn actual_kernel_efbig_on_log_header_refuses_ack_and_preserves_torn_bytes() {
    let scratch = Scratch::new();
    let mut limited = Server::start_limited(&scratch.partition());
    assert_eq!(limited.line(), "RECOVERED 0 0");
    assert_eq!(limited.request("ACTIVATE 1"), "ACTIVE 1");
    // File-size RLIMIT is applied only after activation journal was fsynced.
    // The next physical ATK3 segment write is limited to 16 bytes of its
    // 32-byte header; kernel returns EFBIG on its second write attempt.
    set_fsize_limit(&limited.child, 16);
    assert_eq!(limited.request(&format!("APPEND 0 1 {}", record_hex(0))), "",
               "kernel-short-written header must never produce SYNCED");
    let failure = limited.failure();
    assert!(failure.contains("File too large") || failure.contains("Too large"),
            "expected actual kernel file-size error: {failure}");
    let header_path = scratch.partition().join("00000000000000000000.log");
    let bytes = fs::read(&header_path).unwrap();
    assert!(!bytes.is_empty() && bytes.len() <= 16,
            "must observe kernel partial header, not an application injection");
    let mut recovery = Server::start(&scratch.partition());
    assert_eq!(recovery.line(), "", "torn record must refuse startup");
    let error = recovery.failure();
    assert!(error.contains("torn") || error.contains("corrupt"),
            "must fail closed on uncertain kernel bytes: {error}");
    assert_eq!(fs::read(header_path).unwrap(), bytes);
    println!("M5_ACTUAL_KERNEL_EFBIG_TORN_HEADER=EXECUTED_PASS preserved_bytes={}",bytes.len());
}

#[test]
fn actual_kernel_efbig_on_activation_journal_never_authorizes_ingress() {
    let scratch = Scratch::new();
    let mut writer = Server::start_limited(&scratch.partition());
    assert_eq!(writer.line(), "RECOVERED 0 0");
    set_fsize_limit(&writer.child, 0);
    assert_eq!(writer.request("ACTIVATE 1"), "",
               "failed durable epoch journal cannot claim ACTIVE");
    let err = writer.failure();
    assert!(err.contains("File too large") || err.contains("Too large"),
            "expected OS file-size failure: {err}");
    let journal = scratch.0.join("partition.writer.lock");
    let partial = fs::read(&journal).unwrap();
    assert!(partial.is_empty(), "zero allowed bytes means no epoch persisted");
    let mut normal = Server::start(&scratch.partition());
    assert_eq!(normal.line(), "RECOVERED 0 0");
    assert_eq!(normal.request("ACTIVATE 1"), "ACTIVE 1",
               "unpersisted epoch is never falsely advanced");
    assert_eq!(normal.request("WATERMARK 1"), "NEXT 0 1");
    println!("M5_ACTUAL_KERNEL_EFBIG_JOURNAL=EXECUTED_PASS");
}
