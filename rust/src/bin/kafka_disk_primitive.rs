//! Restricted disk syscall primitive for the real Atto partition actor.
//! HOST SIDE: rust process owns file handles only; it cannot allocate offsets,
//! commit actor state, synthesize Kafka ACKs, or listen on the network.
//! Protocol: RECOVERED next epoch; FENCE session -> FENCED session;
//! APPEND session offset epoch hex -> SYNCED session offset;
//! READ session offset -> BATCH session hex | END; QUIT session -> BYE.
//! READ_RANGE_BIN token from count budget -> RANGE_BIN token count LF,
//! followed by count (4-byte BE length + exact raw bytes) and END_RANGE_BIN LF.
//! Session is a per-activation 128-bit token supplied by the trusted
//! supervisor. The OS writer lock remains the process-level exclusion gate.
//! An OS writer lease is held until process death. Caller MUST be sole trusted
//! supervisor, and the data directory MUST be private, not attacker writable.
use atto_kafka_wire_oracle::durable::{Ack, Config, Log};
use atto_kafka_wire_oracle::supervisor_epoch::EpochLedger;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;

const MAX_LINE: usize = 2 * 65536 + 128;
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
fn setup(args: &[String]) -> io::Result<(Log, File, EpochLedger)> {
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
    let lock = OpenOptions::new().read(true).write(true).create(true).open(lock_path)?;
    if !lock.metadata()?.is_file() { return Err(invalid("unsafe writer lock")); }
    lock.try_lock().map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "partition writer already active"))?;
    // Inspect BEFORE Log::open creates fresh .acked metadata. A directory
    // that already has partition files cannot silently reset its supervisor
    // epoch if .supervisor_epoch was removed after a zero-write activation.
    let was_initialized = if root.exists() {
        fs::read_dir(&root)?.next().transpose()?.is_some()
    } else { false };
    let cfg = Config { max_batch_bytes: 65536, max_segment_bytes: 1048576,
        max_total_bytes: MAX_TOTAL, max_segments: 128 };
    let log = Log::open(&root, cfg)?;
    if log.next_offset() > 100_000 { return Err(invalid("recovery actor offset limit")); }
    let supervisor = EpochLedger::open(&root, log.epoch(),
        was_initialized || log.next_offset() > 0)?;
    Ok((log, lock, supervisor))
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
    let (mut log, _lease, mut supervisor) = setup(&args)?;
    let mut output = BufWriter::new(io::stdout().lock());
    writeln!(output, "RECOVERED {} {}", log.next_offset(), log.epoch())?;
    output.flush()?;
    let input = io::stdin();
    let mut input = BufReader::new(input.lock());
    let mut buffer = String::new();
    let mut session: Option<(String, u64)> = None;
    loop {
        let bytes = bounded_command(&mut input, &mut buffer)?;
        if bytes == 0 { return Ok(()); } // EOF = supervisor death or shutdown
        let command = buffer.trim_end_matches('\n');
        let pieces: Vec<&str> = command.split(' ').collect();
        match pieces.as_slice() {
            ["EPOCH"] if session.is_none() => {
                writeln!(output, "EPOCH {}", supervisor.current())?;
            }
            ["FENCE", token, expected] if session.is_none() => {
                if token.len() != 32 || !token.bytes().all(|c|
                    c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
                    return Err(invalid("invalid runtime-issued activation token"));
                }
                let expected = expected.parse::<u64>()
                    .map_err(|_| invalid("invalid expected supervisor generation"))?;
                if expected != supervisor.current() {
                    return Err(invalid("stale supervisor generation compare"));
                }
                let generation = supervisor.advance()?;
                session = Some(((*token).to_owned(), generation));
                writeln!(output, "FENCED {token} {generation}")?;
            }
            ["FENCE", token] if session.is_none() => {
                if token.len() != 32 || !token.bytes().all(|c|
                    c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
                    return Err(invalid("invalid activation token"));
                }
                // Persist generation BEFORE the actor can become READY, even
                // when this activation appends no records.
                let generation = supervisor.advance()?;
                session = Some(((*token).to_owned(), generation));
                writeln!(output, "FENCED {token} {generation}")?;
            }
            ["QUIT", token] => {
                if session.as_ref().map(|(bound, _)| bound.as_str()) != Some(*token) {
                    return Err(invalid("stale activation QUIT"));
                }
                writeln!(output, "BYE")?; output.flush()?;
                return Ok(());
            }
            ["APPEND", token, offset, epoch, hex] => {
                if session.as_ref().map(|(bound, _)| bound.as_str()) != Some(*token) {
                    return Err(invalid("stale activation APPEND"));
                }
                let offset = offset.parse::<u64>().map_err(|_| invalid("actor offset"))?;
                let epoch = epoch.parse::<u64>().map_err(|_| invalid("actor epoch"))?;
                if session.as_ref().map(|(_, active)| *active) != Some(epoch) {
                    return Err(invalid("stale supervisor generation APPEND"));
                }
                if offset >= 100_000 { return Err(invalid("actor offset quota")); }
                let record = decode(hex)?;
                #[cfg(debug_assertions)]
                let r = match std::env::var("ATTO_KAFKA_TEST_FAULT") {
                    Ok(point) => log.append_test_fault(offset, epoch, &record, Ack::Fsync, &point)?,
                    Err(_) => log.append(offset, epoch, &record, Ack::Fsync)?,
                };
                #[cfg(not(debug_assertions))]
                let r = log.append(offset, epoch, &record, Ack::Fsync)?;
                if !r.fsynced || r.offset != offset { return Err(invalid("fsync receipt failure")); }
                writeln!(output, "SYNCED {token} {epoch} {offset}")?;
            }
            ["READ", token, offset] => {
                if session.as_ref().map(|(bound, _)| bound.as_str()) != Some(*token) {
                    return Err(invalid("stale activation READ"));
                }
                let offset = offset.parse::<u64>().map_err(|_| invalid("read offset"))?;
                let records = log.read_from(offset, 1, 65536)?;
                if let Some(batch) = records.first() {
                    writeln!(output, "BATCH {token} {}", encode(batch))?;
                } else { writeln!(output, "END")?; }
            }
            // A single bounded, activation-fenced read replaces up to 128
            // individual process IPC flushes. All records are CRC-validated
            // by Log::read_from before even the header is emitted.
            // Both read modes share the same strict activation, CRC, offset,
            // count and byte-budget checks. The binary mode removes 2x hex
            // expansion and per-byte ASCII decoding from the Fetch fast path.
            // Output is buffered and only begins after every batch validates.
            ["READ_RANGE" | "READ_RANGE_BIN", token, offset, records, budget] => {
                if session.as_ref().map(|(bound, _)| bound.as_str()) != Some(*token) {
                    return Err(invalid("stale activation READ_RANGE"));
                }
                let offset = offset.parse::<u64>().map_err(|_| invalid("range offset"))?;
                let records = records.parse::<usize>().map_err(|_| invalid("range record count"))?;
                let budget = budget.parse::<usize>().map_err(|_| invalid("range byte budget"))?;
                if records > 128 || budget > 8 * 1024 * 1024 {
                    return Err(invalid("range quota exceeded"));
                }
                let batches = log.read_from(offset, records, budget)?;
                if pieces[0] == "READ_RANGE_BIN" {
                    writeln!(output, "RANGE_BIN {token} {}", batches.len())?;
                    for batch in batches {
                        let length = u32::try_from(batch.len())
                            .map_err(|_| invalid("binary range length overflow"))?;
                        output.write_all(&length.to_be_bytes())?;
                        output.write_all(&batch)?;
                    }
                    writeln!(output, "END_RANGE_BIN {token}")?;
                } else {
                    writeln!(output, "RANGE {token} {}", batches.len())?;
                    for batch in batches {
                        writeln!(output, "BATCH {token} {}", encode(&batch))?;
                    }
                    writeln!(output, "END_RANGE {token}")?;
                }
            }
            ["WATERMARK", token] => {
                if session.as_ref().map(|(bound, _)| bound.as_str()) != Some(*token) {
                    return Err(invalid("stale activation WATERMARK"));
                }
                writeln!(output, "NEXT {token} {}", log.next_offset())?;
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
