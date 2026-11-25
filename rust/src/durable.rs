//! HOST-ONLY crash-recovery oracle. It is NOT the Atto actor or a production storage adapter.
//! The actor supplies offsets and epoch. Cross-process exclusive writer leases are NOT implemented.
use crate::{crc32c, inspect_magic2};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
const HEADER: usize = 32;
const MAGIC: &[u8; 4] = b"ATK3";
const ACK_MAGIC: &[u8; 4] = b"AKC1";
const ACK_FRAME: usize = 24;
const MAX_ACK_BYTES: u64 = 16 * 1024 * 1024;
fn bad(m: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, m) }
fn fence(m: &'static str) -> io::Error { io::Error::new(io::ErrorKind::PermissionDenied, m) }
fn fsync_dir(dir: &Path) -> io::Result<()> { File::open(dir)?.sync_all() }
fn checked_file(path: &Path) -> io::Result<()> {
    let m = fs::symlink_metadata(path)?;
    if m.file_type().is_symlink() || !m.is_file() { return Err(fence("unsafe file type")); }
    Ok(())
}
fn name(base: u64, extension: &str) -> String { format!("{base:020}.{extension}") }
// The separate checksummed acknowledgment ledger makes it impossible for
// recovery to silently trim any offset that was acknowledged after fsync.
// A complete damaged ledger frame is corruption; only an incomplete final
// ledger frame is an unacknowledged in-flight checkpoint.
fn read_ack_floor(root: &Path, has_segments: bool) -> io::Result<(u64, u64)> {
    let path = root.join(".acked");
    match fs::symlink_metadata(&path) {
        Ok(m) if m.file_type().is_symlink() || !m.is_file() =>
            return Err(fence("unsafe acknowledgment ledger")),
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if has_segments { return Err(bad("acknowledgment ledger missing: explicit migration required")); }
            let file = OpenOptions::new().create_new(true).write(true).open(&path)?;
            file.sync_all()?;
            fsync_dir(root)?;
            return Ok((0, 0));
        }
        Err(e) => return Err(e),
    }
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let size = file.metadata()?.len();
    if size > MAX_ACK_BYTES { return Err(bad("acknowledgment ledger quota")); }
    let mut bytes = Vec::with_capacity(size as usize);
    file.read_to_end(&mut bytes)?;
    let complete = bytes.len() / ACK_FRAME * ACK_FRAME;
    let mut floor = 0u64;
    let mut epoch = 0u64;
    for frame in bytes[..complete].chunks_exact(ACK_FRAME) {
        if &frame[..4] != ACK_MAGIC
            || u32::from_be_bytes(frame[20..24].try_into().unwrap()) != crc32c(&frame[..20]) {
            return Err(bad("corrupt acknowledgment checkpoint"));
        }
        let next = u64::from_be_bytes(frame[4..12].try_into().unwrap());
        let generation = u64::from_be_bytes(frame[12..20].try_into().unwrap());
        if next <= floor || generation < epoch { return Err(bad("nonmonotonic acknowledgment checkpoint")); }
        floor = next;
        epoch = generation;
    }
    if complete < bytes.len() {
        file.set_len(complete as u64)?;
        file.sync_all()?;
    }
    Ok((floor, epoch))
}
fn persist_ack(root: &Path, next: u64, epoch: u64) -> io::Result<()> {
    let path = root.join(".acked");
    checked_file(&path)?;
    let mut file = OpenOptions::new().append(true).open(path)?;
    let size = file.metadata()?.len();
    if size % ACK_FRAME as u64 != 0 || size + ACK_FRAME as u64 > MAX_ACK_BYTES {
        return Err(bad("acknowledgment ledger exhausted or damaged"));
    }
    let mut frame = [0u8; ACK_FRAME];
    frame[..4].copy_from_slice(ACK_MAGIC);
    frame[4..12].copy_from_slice(&next.to_be_bytes());
    frame[12..20].copy_from_slice(&epoch.to_be_bytes());
    let checksum = crc32c(&frame[..20]);
    frame[20..24].copy_from_slice(&checksum.to_be_bytes());
    file.write_all(&frame)?;
    file.sync_data()?;
    Ok(())
}

fn checksum(header: &[u8; HEADER], batch: &[u8]) -> u32 {
    let mut bytes = Vec::with_capacity(28 + batch.len());
    bytes.extend_from_slice(&header[..28]);
    bytes.extend_from_slice(batch);
    crc32c(&bytes)
}
fn validate(header: &[u8; HEADER], batch: &[u8], offset: u64, epoch: u64) -> io::Result<u64> {
    if &header[..4] != MAGIC { return Err(bad("bad log magic")); }
    let disk_offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
    let disk_epoch = u64::from_be_bytes(header[12..20].try_into().unwrap());
    let n = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
    let header_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());
    let crc = u32::from_be_bytes(header[28..32].try_into().unwrap());
    if header_crc != crc32c(&header[..24]) { return Err(bad("header CRC32C")); }
    if disk_offset != offset || disk_epoch < epoch { return Err(bad("offset or epoch fencing")); }
    if n != batch.len() || checksum(header, batch) != crc { return Err(bad("log CRC32C")); }
    let record = inspect_magic2(batch).map_err(bad)?;
    if record.base_offset != offset as i64 || record.record_count != 1
        || record.last_offset_delta != 0 { return Err(bad("Kafka record continuity")); }
    Ok(disk_epoch)
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ack { Write, Fsync }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FaultPoint { None, AfterSegmentSync, BeforeAckCheckpoint, AfterAckCheckpoint }
impl FaultPoint {
    fn at(self, point: Self) -> io::Result<()> {
        if self == point {
            Err(io::Error::other("injected storage barrier failure (debug tests only)"))
        } else { Ok(()) }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub max_batch_bytes: usize,
    pub max_segment_bytes: u64,
    pub max_total_bytes: u64,
    pub max_segments: usize,
}
impl Default for Config {
    fn default() -> Self { Self { max_batch_bytes: 65536, max_segment_bytes: 1048576,
        max_total_bytes: 67108864, max_segments: 128 } }
}
impl Config {
    fn check(self) -> io::Result<()> {
        if self.max_batch_bytes < 61 || self.max_batch_bytes > 8*1024*1024
            || self.max_segment_bytes < (HEADER + self.max_batch_bytes) as u64
            || self.max_total_bytes < self.max_segment_bytes
            || self.max_segments == 0 || self.max_segments > 4096 {
            return Err(bad("invalid storage quotas"));
        }
        Ok(())
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Receipt { pub offset: u64, pub epoch: u64, pub fsynced: bool }
#[derive(Debug)]
struct Segment { base: u64, end: u64, bytes: u64, positions: Vec<u64> }
#[derive(Debug)]
pub struct Log {
    root: PathBuf, config: Config, segments: Vec<Segment>,
    next: u64, epoch: u64, bytes: u64, ack_floor: u64, ack_epoch: u64, poisoned: bool,
}
impl Log {
    pub fn open(path: impl AsRef<Path>, config: Config) -> io::Result<Self> {
        config.check()?;
        let root = path.as_ref().to_path_buf();
        if !root.exists() {
            fs::create_dir(&root)?;
            fsync_dir(root.parent().ok_or_else(|| bad("no directory parent"))?)?;
        }
        let meta = fs::symlink_metadata(&root)?;
        if meta.file_type().is_symlink() || !meta.is_dir() { return Err(fence("unsafe log directory")); }
        let mut bases = Vec::new();
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            checked_file(&entry.path())?;
            let filename = entry.file_name();
            let s = filename.to_str().ok_or_else(|| bad("non-UTF8 name"))?;
            if s == ".acked" || s == ".supervisor_epoch" { continue; }
            let stem = s.strip_suffix(".log").or_else(|| s.strip_suffix(".index"))
                .or_else(|| s.strip_suffix(".index.tmp")).ok_or_else(|| bad("unexpected log file"))?;
            if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
                return Err(bad("noncanonical segment name"));
            }
            let base: u64 = stem.parse().map_err(|_| bad("offset overflow"))?;
            if s.ends_with(".index.tmp") { fs::remove_file(entry.path())?; }
            else if s.ends_with(".log") { bases.push(base); }
        }
        bases.sort_unstable();
        if bases.len() > config.max_segments { return Err(bad("too many segments")); }
        if bases.first().is_some_and(|v| *v != 0) { return Err(bad("partition begins at wrong offset")); }
        let (ack_floor, ack_epoch) = read_ack_floor(&root, !bases.is_empty())?;
        let mut log = Self { root, config, segments: Vec::new(),
            next: 0, epoch: 0, bytes: 0, ack_floor, ack_epoch, poisoned: false };
        for (i, &base) in bases.iter().enumerate() {
            if base != log.next { return Err(bad("segment offset gap or overlap")); }
            log.recover_segment(base, i + 1 == bases.len())?;
        }
        if log.next < ack_floor || log.epoch < ack_epoch {
            return Err(bad("previously acknowledged records or leader epoch missing"));
        }
        Ok(log)
    }
    fn path(&self, base: u64, ext: &str) -> PathBuf { self.root.join(name(base, ext)) }
    fn rebuild_index(&self, base: u64, index: &[u8]) -> io::Result<()> {
        let dst = self.path(base, "index");
        match fs::symlink_metadata(&dst) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() =>
                return Err(fence("unsafe index")),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let tmp = self.path(base, "index.tmp");
        let mut file = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        file.write_all(index)?;
        file.sync_all()?;
        fs::rename(tmp, dst)?;
        fsync_dir(&self.root)
    }
    fn recover_segment(&mut self, base: u64, last: bool) -> io::Result<()> {
        let path = self.path(base, "log");
        checked_file(&path)?;
        let mut file = OpenOptions::new().read(true).write(last).open(&path)?;
        let mut size = file.metadata()?.len();
        if size > self.config.max_segment_bytes { return Err(bad("segment quota")); }
        let mut cursor = 0u64;
        let mut index = Vec::new();
        let mut positions = Vec::new();
        while cursor < size {
            if size - cursor < HEADER as u64 {
                if !last { return Err(bad("torn non-final header")); }
                if self.next < self.ack_floor { return Err(bad("torn fsync-acknowledged header")); }
                file.set_len(cursor)?; file.sync_all()?; size = cursor; break;
            }
            file.seek(SeekFrom::Start(cursor))?;
            let mut head = [0u8; HEADER];
            file.read_exact(&mut head)?;
            if &head[..4] != MAGIC { return Err(bad("corrupt log header")); }
            let header_crc = u32::from_be_bytes(head[24..28].try_into().unwrap());
            if header_crc != crc32c(&head[..24]) { return Err(bad("corrupt header CRC32C")); }
            let len = u32::from_be_bytes(head[20..24].try_into().unwrap()) as usize;
            if len < 61 || len > self.config.max_batch_bytes { return Err(bad("corrupt length")); }
            let end = cursor.checked_add(HEADER as u64 + len as u64)
                .ok_or_else(|| bad("length overflow"))?;
            if end > size {
                if !last { return Err(bad("torn non-final payload")); }
                if self.next < self.ack_floor { return Err(bad("torn fsync-acknowledged payload")); }
                file.set_len(cursor)?; file.sync_all()?; size = cursor; break;
            }
            let mut bytes = vec![0u8; len];
            file.read_exact(&mut bytes)?;
            self.epoch = validate(&head, &bytes, self.next, self.epoch)?;
            index.extend_from_slice(&self.next.to_be_bytes());
            index.extend_from_slice(&cursor.to_be_bytes());
            positions.push(cursor); // built only from CRC-verified sequential entries
            self.next = self.next.checked_add(1).ok_or_else(|| bad("offset overflow"))?;
            cursor = end;
        }
        self.bytes = self.bytes.checked_add(size).ok_or_else(|| bad("total byte overflow"))?;
        if self.bytes > self.config.max_total_bytes { return Err(bad("total byte quota")); }
        self.rebuild_index(base, &index)?;
        if !last && size == 0 { return Err(bad("empty non-final segment")); }
        self.segments.push(Segment { base, end: self.next, bytes: size, positions });
        Ok(())
    }
    fn rotate(&mut self) -> io::Result<()> {
        if self.segments.len() >= self.config.max_segments { return Err(bad("segment-count quota")); }
        let base = self.next;
        let f = OpenOptions::new().create_new(true).write(true).open(self.path(base, "log"))?;
        f.sync_all()?;
        let idx = OpenOptions::new().create_new(true).write(true).open(self.path(base, "index"))?;
        idx.sync_all()?;
        fsync_dir(&self.root)?;
        self.segments.push(Segment { base, end: base, bytes: 0, positions: Vec::new() });
        Ok(())
    }
    pub fn next_offset(&self) -> u64 { self.next }
    pub fn segment_count(&self) -> usize { self.segments.len() }
    pub fn epoch(&self) -> u64 { self.epoch }
    pub fn append(&mut self, offset: u64, epoch: u64, batch: &[u8], ack: Ack) -> io::Result<Receipt> {
        self.append_inner(offset, epoch, batch, ack, FaultPoint::None)
    }
    /// Debug-only deterministic power-interruption proxy. It injects an I/O
    /// error between logical durability barriers; it is NOT a real power cut.
    #[cfg(debug_assertions)]
    pub fn append_test_fault(&mut self, offset: u64, epoch: u64, batch: &[u8],
        ack: Ack, phase: &str) -> io::Result<Receipt> {
        let point = match phase {
            "after_segment_sync" => FaultPoint::AfterSegmentSync,
            "before_ack_checkpoint" => FaultPoint::BeforeAckCheckpoint,
            "after_ack_checkpoint" => FaultPoint::AfterAckCheckpoint,
            _ => return Err(bad("unknown debug fault phase")),
        };
        if ack != Ack::Fsync { return Err(bad("test faults require fsync ack")); }
        self.append_inner(offset, epoch, batch, ack, point)
    }
    fn append_inner(&mut self, offset: u64, epoch: u64, batch: &[u8], ack: Ack,
        fault: FaultPoint) -> io::Result<Receipt> {
        if self.poisoned { return Err(fence("poisoned; restart and recover")); }
        if offset != self.next || offset > i64::MAX as u64 || epoch < self.epoch {
            return Err(bad("stale, duplicate or gapped actor offset/epoch"));
        }
        if batch.len() < 61 || batch.len() > self.config.max_batch_bytes { return Err(bad("batch quota")); }
        let mut head = [0u8; HEADER];
        head[..4].copy_from_slice(MAGIC);
        head[4..12].copy_from_slice(&offset.to_be_bytes());
        head[12..20].copy_from_slice(&epoch.to_be_bytes());
        head[20..24].copy_from_slice(&(batch.len() as u32).to_be_bytes());
        let header_crc = crc32c(&head[..24]);
        head[24..28].copy_from_slice(&header_crc.to_be_bytes());
        let crc = checksum(&head, batch);
        head[28..32].copy_from_slice(&crc.to_be_bytes());
        validate(&head, batch, offset, self.epoch)?;
        let size = HEADER as u64 + batch.len() as u64;
        if size > self.config.max_segment_bytes || self.bytes.checked_add(size)
            .is_none_or(|n| n > self.config.max_total_bytes) { return Err(bad("disk quota")); }
        let operation = (|| -> io::Result<()> {
            if self.segments.last().is_none_or(|s| s.bytes + size > self.config.max_segment_bytes) {
                self.rotate()?;
            }
            let seg = self.segments.last().ok_or_else(|| bad("missing segment"))?;
            let path = self.path(seg.base, "log");
            let idxpath = self.path(seg.base, "index");
            checked_file(&path)?;
            checked_file(&idxpath)?;
            let mut file = OpenOptions::new().append(true).open(path)?;
            if file.metadata()?.len() != seg.bytes { return Err(fence("concurrent file modification")); }
            file.write_all(&head)?;
            file.write_all(batch)?;
            if ack == Ack::Fsync {
                file.sync_data()?;
                fault.at(FaultPoint::AfterSegmentSync)?;
            }
            let mut index = OpenOptions::new().append(true).open(idxpath)?;
            if index.metadata()?.len() != (seg.end - seg.base) * 16 {
                return Err(fence("concurrent index modification"));
            }
            index.write_all(&offset.to_be_bytes())?;
            index.write_all(&seg.bytes.to_be_bytes())?;
            if ack == Ack::Fsync {
                index.sync_data()?;
                fault.at(FaultPoint::BeforeAckCheckpoint)?;
                // This barrier follows log+index fsync. It MUST complete
                // before the actor can receive a successful SYNCED receipt.
                persist_ack(&self.root, offset + 1, epoch)?;
                fault.at(FaultPoint::AfterAckCheckpoint)?;
            }
            Ok(())
        })();
        if let Err(err) = operation { self.poisoned = true; return Err(err); }
        let seg = self.segments.last_mut().ok_or_else(|| bad("missing segment"))?;
        seg.positions.push(seg.bytes);
        seg.bytes += size; seg.end += 1;
        self.bytes += size; self.next += 1; self.epoch = epoch;
        if ack == Ack::Fsync { self.ack_floor = self.next; self.ack_epoch = epoch; }
        Ok(Receipt { offset, epoch, fsynced: ack == Ack::Fsync })
    }
    /// Range fetch uses in-memory positions created only by CRC-validated
    /// recovery or successful append, not an untrusted on-disk index.
    /// Memory cost is at most 8 bytes per admitted record.
    pub fn read_from(&self, offset: u64, max_records: usize, max_bytes: usize)
        -> io::Result<Vec<Vec<u8>>> {
        if self.poisoned { return Err(fence("poisoned")); }
        if max_records > 4096 || max_bytes as u64 > self.config.max_total_bytes || offset > self.next {
            return Err(bad("fetch quota/offset"));
        }
        let mut result = Vec::new();
        let mut used = 0usize;
        for seg in &self.segments {
            if seg.end <= offset || result.len() == max_records { continue; }
            let first = offset.max(seg.base);
            let path = self.path(seg.base, "log");
            checked_file(&path)?;
            let mut file = File::open(path)?;
            if file.metadata()?.len() != seg.bytes { return Err(bad("segment changed during read")); }
            let mut expected = first;
            while expected < seg.end && result.len() < max_records {
                let slot = (expected - seg.base) as usize;
                let pos = *seg.positions.get(slot).ok_or_else(|| bad("missing verified position"))?;
                file.seek(SeekFrom::Start(pos))?;
                let mut head = [0u8; HEADER];
                file.read_exact(&mut head)?;
                let header_crc = u32::from_be_bytes(head[24..28].try_into().unwrap());
                if header_crc != crc32c(&head[..24]) { return Err(bad("fetch header CRC32C")); }
                let n = u32::from_be_bytes(head[20..24].try_into().unwrap()) as usize;
                if n < 61 || n > self.config.max_batch_bytes
                    || pos.checked_add(HEADER as u64 + n as u64)
                        .is_none_or(|end| end > seg.bytes) {
                    return Err(bad("fetch frame length"));
                }
                if used.checked_add(n).is_none_or(|total| total > max_bytes) {
                    return Ok(result);
                }
                let mut batch = vec![0; n];
                file.read_exact(&mut batch)?;
                validate(&head, &batch, expected, 0)?;
                used += n; result.push(batch);
                expected += 1;
            }
        }
        Ok(result)
    }
}
