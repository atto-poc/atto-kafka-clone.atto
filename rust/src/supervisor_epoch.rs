//! Single-node supervisor-generation admission ledger.
//! HOST FILE CAPABILITY ONLY: this does not own Kafka offsets, ACKs or actor
//! state. It is synchronized before the Atto actor can reach READY.
//!
//! Every activation reserves one u64 epoch (starting at 1) using a CRC32C
//! append-only file. The Rust helper holds an OS writer lease externally.
//! A missing ledger alongside existing segments requires offline migration.
//! Torn/corrupt epoch frames fail closed rather than recycling generations.
//! This is NOT protection from malicious filesystem rollback or torn SSD fsync.
use crate::crc32c;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const NAME: &str = ".supervisor_epoch";
const MAGIC: &[u8; 4] = b"EPS1";
const FRAME: usize = 16;
const LIMIT: u64 = 16 * 1024 * 1024;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub struct EpochLedger {
    path: PathBuf,
    last: u64,
    poisoned: bool,
}
impl EpochLedger {
    pub fn open(root: &Path, log_epoch: u64, has_existing_partition_metadata: bool) -> io::Result<Self> {
        let path = root.join(NAME);
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(invalid("unsafe supervisor epoch file"));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if has_existing_partition_metadata {
                    return Err(invalid("initialized partition requires offline supervisor-epoch migration"));
                }
                let mut file = OpenOptions::new().create_new(true).write(true).open(&path)?;
                // A CRC-protected generation-zero anchor distinguishes an
                // initialized ledger from a truncated-to-empty ledger.
                let mut genesis = [0u8; FRAME];
                genesis[..4].copy_from_slice(MAGIC);
                let checksum = crc32c(&genesis[..12]);
                genesis[12..16].copy_from_slice(&checksum.to_be_bytes());
                file.write_all(&genesis)?;
                file.sync_all()?;
                File::open(root)?.sync_all()?;
            }
            Err(error) => return Err(error),
        }
        let mut file = File::open(&path)?;
        let size = file.metadata()?.len();
        if size < FRAME as u64 || size > LIMIT || size % FRAME as u64 != 0 {
            return Err(invalid("supervisor epoch truncated or oversized"));
        }
        let mut bytes = Vec::with_capacity(size as usize);
        file.read_to_end(&mut bytes)?;
        let mut last = 0u64;
        for (i, frame) in bytes.chunks_exact(FRAME).enumerate() {
            if &frame[..4] != MAGIC ||
                u32::from_be_bytes(frame[12..16].try_into().unwrap()) != crc32c(&frame[..12]) {
                return Err(invalid("supervisor epoch CRC32C"));
            }
            let current = u64::from_be_bytes(frame[4..12].try_into().unwrap());
            if i == 0 {
                if current != 0 { return Err(invalid("missing generation-zero anchor")); }
            } else if current != last.checked_add(1)
                .ok_or_else(|| invalid("supervisor epoch overflow"))? {
                return Err(invalid("stale, duplicate or gapped supervisor epoch"));
            }
            last = current;
        }
        if last < log_epoch {
            return Err(invalid("supervisor epoch behind validated durable log"));
        }
        Ok(Self { path, last, poisoned: false })
    }

    pub fn current(&self) -> u64 { self.last }

    pub fn advance(&mut self) -> io::Result<u64> {
        if self.poisoned { return Err(invalid("supervisor epoch ledger poisoned")); }
        let next = self.last.checked_add(1).ok_or_else(|| invalid("supervisor epoch overflow"))?;
        let mut frame = [0u8; FRAME];
        frame[..4].copy_from_slice(MAGIC);
        frame[4..12].copy_from_slice(&next.to_be_bytes());
        let checksum = crc32c(&frame[..12]);
        frame[12..16].copy_from_slice(&checksum.to_be_bytes());
        let operation = (|| -> io::Result<()> {
            let meta = fs::symlink_metadata(&self.path)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(invalid("unsafe supervisor epoch during activation"));
            }
            let mut file = OpenOptions::new().append(true).open(&self.path)?;
            if file.metadata()?.len() != (self.last + 1) * FRAME as u64 ||
                file.metadata()?.len() + FRAME as u64 > LIMIT {
                return Err(invalid("supervisor epoch file changed or exhausted"));
            }
            file.write_all(&frame)?;
            file.sync_data()?;
            Ok(())
        })();
        if let Err(error) = operation {
            self.poisoned = true;
            return Err(error);
        }
        self.last = next;
        Ok(next)
    }
}
