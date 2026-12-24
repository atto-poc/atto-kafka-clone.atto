//! Restricted disk syscall primitive for the real Atto partition actor.
//! HOST SIDE: rust process owns file handles only; it cannot allocate offsets,
//! commit actor state, synthesize Kafka ACKs, or listen on the network.
//! Protocol: RECOVERED <next> <epoch>; APPEND offset epoch hex -> SYNCED offset;
//! READ offset -> BATCH hex | END; QUIT -> BYE.
//! An OS writer lease is held until process death. Caller MUST be sole trusted
//! supervisor, and the data directory MUST be private, not attacker writable.
use atto_kafka_wire_oracle::durable::{Ack, Config, Log};
use atto_kafka_wire_oracle::crc32c;
#[cfg(feature = "fault-injection")]
use atto_kafka_wire_oracle::durable::FaultPhase;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;


#[cfg(feature = "fault-injection")]
fn test_fault_phase() -> io::Result<Option<FaultPhase>> {
    let raw = match std::env::var("ATTO_KAFKA_TEST_FAULT") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(_) => return Err(invalid("invalid fault test env")),
    };
    let phase = match raw.as_str() {
        "BEFORE_ROTATE" => FaultPhase::BeforeRotate,
        "AFTER_ROTATE" => FaultPhase::AfterRotate,
        "BEFORE_WRITE" => FaultPhase::BeforeWrite,
        "AFTER_HEADER_WRITE" => FaultPhase::AfterHeaderWrite,
        "AFTER_PAYLOAD_WRITE" => FaultPhase::AfterPayloadWrite,
        "BLOCK_BEFORE_LOG_FSYNC" => FaultPhase::BeforeLogFsync,
        "AFTER_LOG_FSYNC" => FaultPhase::AfterLogFsync,
        "AFTER_INDEX_WRITE" => FaultPhase::AfterIndexWrite,
        "AFTER_INDEX_FSYNC" => FaultPhase::AfterIndexFsync,
        _ => return Err(invalid("unknown fault test phase")),
    };
    eprintln!("ATK3_FAULT_INJECTION_TEST_BINARY=ENABLED phase={raw}");
    Ok(Some(phase))
}
// Only explicit fault-injection builds may synchronize with this test gate.
// Production binaries neither read the environment variable nor sleep here.
#[cfg(feature = "fault-injection")]
fn block_at_fsync_boundary() -> io::Result<()> {
    use std::time::{Duration, Instant};
    let raw = std::env::var_os("ATTO_KAFKA_TEST_GATE_DIR")
        .ok_or_else(|| invalid("missing test gate directory"))?;
    let dir = PathBuf::from(raw);
    if !dir.is_absolute() { return Err(invalid("test gate directory must be absolute")); }
    let meta = fs::symlink_metadata(&dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(invalid("unsafe test gate directory"));
    }
    let mut reached = OpenOptions::new().write(true).create_new(true)
        .open(dir.join("reached"))?;
    reached.write_all(b"BEFORE_LOG_FSYNC\n")?;
    reached.sync_all()?;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(15) {
        if dir.join("release").exists() { return Ok(()); }
        std::thread::sleep(Duration::from_millis(20));
    }
    Err(io::Error::new(io::ErrorKind::TimedOut, "test fsync barrier expired"))
}

const MAX_LINE: usize = 2 * 65536 + 128;
const MAX_ACTOR_EPOCH: u64 = 2_147_483_647;
const FENCE_ENTRY: usize = 16;
const FENCE_MAGIC: &[u8;4] = b"EPC1";

// The append-only, CRC-validated activation journal occupies the SAME file
// as the exclusive OS writer lease, outside ATK3's scanned partition.
// A torn journal fails closed. Never reuse an activation after crash.
fn last_supervisor_epoch(lease: &mut File, recovered_log_epoch: u64) -> io::Result<u64> {
    let size = lease.metadata()?.len();
    if size % FENCE_ENTRY as u64 != 0 || size > 16 * 1_000_000 {
        return Err(invalid("torn or overquota activation journal"));
    }
    lease.seek(SeekFrom::Start(0))?;
    let mut last = 0u64;
    for _ in 0..size / FENCE_ENTRY as u64 {
        let mut entry = [0u8; FENCE_ENTRY];
        lease.read_exact(&mut entry)?;
        if &entry[..4] != FENCE_MAGIC { return Err(invalid("invalid epoch journal magic")); }
        let epoch = u64::from_be_bytes(entry[4..12].try_into().unwrap());
        let crc = u32::from_be_bytes(entry[12..16].try_into().unwrap());
        if crc != crc32c(&entry[..12]) || epoch <= last || epoch > MAX_ACTOR_EPOCH {
            return Err(invalid("corrupt or regressed supervisor epoch"));
        }
        last = epoch;
    }
    Ok(last.max(recovered_log_epoch))
}
fn persist_supervisor_epoch(lease: &mut File, proposed: u64, previous: u64)
    -> io::Result<()> {
    if previous >= MAX_ACTOR_EPOCH || proposed != previous + 1 {
        return Err(invalid("supervisor epoch must advance exactly once"));
    }
    let mut entry = [0u8; FENCE_ENTRY];
    entry[..4].copy_from_slice(FENCE_MAGIC);
    entry[4..12].copy_from_slice(&proposed.to_be_bytes());
    let checksum = crc32c(&entry[..12]);
    entry[12..16].copy_from_slice(&checksum.to_be_bytes());
    lease.seek(SeekFrom::End(0))?;
    lease.write_all(&entry)?;
    // ACTIVE must not be emitted until write+sync of this activation.
    lease.sync_all()
}
const MAX_TOTAL: u64 = 64 * 1024 * 1024;
fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidInput, message) }
fn decode(hex: &str) -> io::Result<Vec<u8>> {
    if hex.len() < 122 || hex.len() > 2 * 65536 || hex.len() % 2 != 0 {
        return Err(invalid("invalid hex length"));
    }
    fn nibble(c: u8) -> io::Result<u8> {
        match c { b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            _ => Err(invalid("noncanonical lowercase hex")) }
    }
    let mut result = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().chunks_exact(2) {
        result.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Ok(result)
}
fn encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 15) as usize] as char);
    }
    s
}
fn setup(args: &[String]) -> io::Result<(Log, File, u64)> {
    if args.len() != 3 || args[1] != "--data-dir" {
        return Err(invalid("usage: kafka_disk_primitive --data-dir PRIVATE_ROOT"));
    }
    let root = PathBuf::from(&args[2]);
    if !root.is_absolute() { return Err(invalid("absolute partition data directory required")); }
    let root_parent = root.parent().ok_or_else(|| invalid("data directory requires parent"))?;
    let meta = fs::symlink_metadata(root_parent)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(invalid("unsafe data directory parent"));
    }
    // The lock file is outside the scanned partition. Rust's OS lock is
    // released even if the process receives SIGKILL.
    let base = root.file_name().ok_or_else(|| invalid("partition directory missing name"))?
        .to_str().ok_or_else(|| invalid("non-UTF8 data directory"))?;
    if base.is_empty() || base == "." || base == ".." { return Err(invalid("invalid partition name")); }
    let lock_path = root_parent.join(format!("{base}.writer.lock"));
    if let Ok(meta) = fs::symlink_metadata(&lock_path) {
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(invalid("symlink or nonregular writer lock"));
        }
    }
    let lock_existed = lock_path.exists();
    let mut lock = OpenOptions::new().read(true).write(true).create(true).open(lock_path)?;
    if !lock.metadata()?.is_file() { return Err(invalid("unsafe writer lock")); }
    lock.try_lock().map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "partition writer already active"))?;
    if !lock_existed {
        File::open(root_parent)?.sync_all()?; // durable new lock journal dirent
    }
    let cfg = Config { max_batch_bytes: 65536, max_segment_bytes: 1048576,
        max_total_bytes: MAX_TOTAL, max_segments: 128 };
    let log = Log::open(root, cfg)?;
    if log.next_offset() > 100_000 { return Err(invalid("recovery actor offset limit")); }
    let last_epoch = last_supervisor_epoch(&mut lock, log.epoch())?;
    if last_epoch >= MAX_ACTOR_EPOCH { return Err(invalid("supervisor epoch exhausted")); }
    Ok((log, lock, last_epoch))
}
fn bounded_command<R: BufRead>(input: &mut R, result: &mut String) -> io::Result<usize> {
    result.clear();
    loop {
        let (n, newline) = {
            let available = input.fill_buf()?;
            if available.is_empty() {
                return if result.is_empty() { Ok(0) } else { Err(invalid("unterminated IPC line")) };
            }
            let n = available.iter().position(|b| *b == b'\n')
                .map_or(available.len(), |p| p + 1);
            if result.len() + n > MAX_LINE { return Err(invalid("oversized IPC line")); }
            let text = std::str::from_utf8(&available[..n])
                .map_err(|_| invalid("non-ASCII IPC input"))?;
            if !text.is_ascii() { return Err(invalid("non-ASCII IPC command")); }
            result.push_str(text);
            (n, available[n - 1] == b'\n')
        };
        input.consume(n);
        if newline { return Ok(result.len()); }
    }
}
fn run() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    // No fault selector or environment read exists in the ordinary
    // production build. The feature must be explicitly compiled in CI.
    #[cfg(feature = "fault-injection")]
    let test_fault = test_fault_phase()?;
    let (mut log, mut lease, last_epoch) = setup(&args)?;
    let mut activated = None::<u64>;
    let mut output = BufWriter::new(io::stdout().lock());
    // The Rust primitive does not choose the new epoch. Only the trusted
    // supervisor may request exactly last_epoch + 1 after recovery.
    writeln!(output, "RECOVERED {} {}", log.next_offset(), last_epoch)?;
    output.flush()?;
    let input = io::stdin();
    let mut input = BufReader::new(input.lock());
    let mut buffer = String::new();
    loop {
        let bytes = bounded_command(&mut input, &mut buffer)?;
        if bytes == 0 { return Ok(()); } // EOF = supervisor death or shutdown
        let command = buffer.trim_end_matches('\n');
        if command == "QUIT" {
            writeln!(output, "BYE")?; output.flush()?;
            return Ok(());
        }
        let pieces: Vec<&str> = command.split(' ').collect();
        if activated.is_none() {
            match pieces.as_slice() {
                ["ACTIVATE", proposed] => {
                    let proposed = proposed.parse::<u64>().map_err(|_| invalid("activation epoch"))?;
                    persist_supervisor_epoch(&mut lease, proposed, last_epoch)?;
                    log.activate_epoch(proposed)?;
                    activated = Some(proposed);
                    writeln!(output, "ACTIVE {proposed}")?;
                    output.flush()?;
                    continue;
                }
                _ => return Err(invalid("trusted supervisor activation required")),
            }
        }
        let active_epoch = activated.ok_or_else(|| invalid("not activated"))?;
        match pieces.as_slice() {
            ["APPEND", offset, epoch, hex] => {
                let offset = offset.parse::<u64>().map_err(|_| invalid("actor offset"))?;
                let record_epoch = epoch.parse::<u64>().map_err(|_| invalid("actor epoch"))?;
                if record_epoch != active_epoch { return Err(invalid("stale actor generation")); }
                if offset >= 100_000 { return Err(invalid("actor offset quota")); }
                let record = decode(hex)?;
                #[cfg(feature = "fault-injection")]
                let r = if let Some(fault) = test_fault {
                    log.append_fault_injected(offset, record_epoch, &record, Ack::Fsync, |phase| {
                        if phase == fault {
                            if phase == FaultPhase::BeforeLogFsync {
                                return block_at_fsync_boundary();
                            }
                            return Err(io::Error::new(io::ErrorKind::Other,
                                format!("INJECTED_ATK3_FAULT_{phase:?}")));
                        }
                        Ok(())
                    })?
                } else {
                    log.append(offset, record_epoch, &record, Ack::Fsync)?
                };
                #[cfg(not(feature = "fault-injection"))]
                let r = log.append(offset, record_epoch, &record, Ack::Fsync)?;
                if !r.fsynced || r.offset != offset { return Err(invalid("fsync receipt failure")); }
                if r.epoch != active_epoch { return Err(invalid("fsync generation mismatch")); }
                writeln!(output, "SYNCED {offset} {active_epoch}")?;
            }
            ["READ", offset, supplied] => {
                if supplied.parse::<u64>().map_err(|_| invalid("read epoch"))? != active_epoch {
                    return Err(invalid("stale read generation"));
                }
                let offset = offset.parse::<u64>().map_err(|_| invalid("read offset"))?;
                let records = log.read_from(offset, 1, 65536)?;
                if let Some(batch) = records.first() {
                    writeln!(output, "BATCH {active_epoch} {}", encode(batch))?;
                } else { writeln!(output, "END {active_epoch}")?; }
            }
            ["WATERMARK", supplied] => {
                if supplied.parse::<u64>().map_err(|_| invalid("watermark epoch"))? != active_epoch {
                    return Err(invalid("stale watermark generation"));
                }
                writeln!(output, "NEXT {} {active_epoch}", log.next_offset())?;
            }
            _ => return Err(invalid("unknown storage IPC command")),
        }
        output.flush()?;
    }
}
fn main() {
    if let Err(error) = run() {
        eprintln!("KAFKA_DISK_PRIMITIVE_FAIL={:?}: {}", error.kind(), error);
        std::process::exit(1);
    }
}
