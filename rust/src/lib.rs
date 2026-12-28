#![forbid(unsafe_code)]
//! Independent Rust oracle for uncompressed Kafka magic-2 record batches.
//! TEST-ONLY. No Kafka broker, disk persistence, or Atto guest implementation.
#[derive(Debug, PartialEq, Eq)]
pub struct BatchInfo {
    pub base_offset: i64,
    pub last_offset_delta: i32,
    pub record_count: i32,
    pub leader_epoch: i32,
}
pub fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ 0x82f63b78 } else { crc >> 1 };
        }
    }
    !crc
}
struct Cursor<'a> { data: &'a [u8], pos: usize }
impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self { Self { data, pos: 0 } }
    fn left(&self) -> usize { self.data.len() - self.pos }
    fn take(&mut self, n: usize) -> Result<&'a [u8], &'static str> {
        let end = self.pos.checked_add(n).ok_or("overflow")?;
        if end > self.data.len() { return Err("truncated record"); }
        let out = &self.data[self.pos..end]; self.pos = end; Ok(out)
    }
    fn byte(&mut self) -> Result<u8, &'static str> { Ok(self.take(1)?[0]) }
    fn int(&mut self) -> Result<i32, &'static str> {
        let mut v = 0u32;
        for i in 0..5 {
            let b = self.byte()?;
            if i == 4 && b & 0xf0 != 0 { return Err("varint32 overflow"); }
            v |= ((b & 0x7f) as u32) << (7 * i);
            if b & 0x80 == 0 {
                if i > 0 && b == 0 { return Err("noncanonical varint32"); }
                return Ok(((v >> 1) as i32) ^ (-((v & 1) as i32)));
            }
        }
        Err("unterminated varint32")
    }
    fn long(&mut self) -> Result<i64, &'static str> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.byte()?;
            if i == 9 && b & 0xfe != 0 { return Err("varint64 overflow"); }
            v |= ((b & 0x7f) as u64) << (7 * i);
            if b & 0x80 == 0 {
                if i > 0 && b == 0 { return Err("noncanonical varint64"); }
                return Ok(((v >> 1) as i64) ^ (-((v & 1) as i64)));
            }
        }
        Err("unterminated varint64")
    }
    fn nullable(&mut self, limit: usize) -> Result<(), &'static str> {
        let n = self.int()?;
        if n < -1 { return Err("negative nullable length"); }
        if n >= 0 {
            let n = n as usize;
            if n > limit { return Err("oversize nullable"); }
            self.take(n)?;
        }
        Ok(())
    }
}
/// Stored uncompressed batch profile: sparse and empty compacted batches are valid.
pub fn inspect_magic2(bytes: &[u8]) -> Result<BatchInfo, &'static str> {
    if bytes.len() < 61 || bytes.len() > 8 * 1024 * 1024 { return Err("size"); }
    let length = i32::from_be_bytes(bytes[8..12].try_into().map_err(|_| "length")?);
    if length < 49 || (length as usize).checked_add(12) != Some(bytes.len()) {
        return Err("batch length");
    }
    if bytes[16] != 2 { return Err("magic"); }
    let expected = u32::from_be_bytes(bytes[17..21].try_into().map_err(|_| "crc")?);
    if crc32c(&bytes[21..]) != expected { return Err("CRC32C"); }
    let attrs = u16::from_be_bytes(bytes[21..23].try_into().map_err(|_| "attrs")?);
    if attrs & 0x7 != 0 || attrs & 0x30 != 0 { return Err("unsupported compression/transaction"); }
    let base = i64::from_be_bytes(bytes[0..8].try_into().map_err(|_| "base")?);
    let leader_epoch = i32::from_be_bytes(bytes[12..16].try_into().map_err(|_| "epoch")?);
    let delta = i32::from_be_bytes(bytes[23..27].try_into().map_err(|_| "delta")?);
    let count = i32::from_be_bytes(bytes[57..61].try_into().map_err(|_| "count")?);
    if base < 0 || delta < 0 || base.checked_add(i64::from(delta)).is_none()
        || !(0..=100_000).contains(&count) || (count > 0 && delta < count - 1) {
        return Err("invalid offset/record count");
    }
    let mut region = Cursor::new(&bytes[61..]);
    let mut previous = -1;
    for _ in 0..count {
        let size = region.int()?;
        if size < 0 { return Err("negative record size"); }
        let mut rec = Cursor::new(region.take(size as usize)?);
        if rec.byte()? != 0 { return Err("record attributes"); }
        rec.long()?; // timestamp delta
        let offset = rec.int()?;
        if offset <= previous || offset > delta { return Err("record offset"); }
        previous = offset;
        rec.nullable(8*1024*1024)?;
        rec.nullable(8*1024*1024)?;
        let headers = rec.int()?;
        if !(0..=128).contains(&headers) { return Err("header count"); }
        for _ in 0..headers {
            let key = rec.int()?;
            if !(0..=1024).contains(&key) { return Err("header key"); }
            rec.take(key as usize)?;
            rec.nullable(8*1024*1024)?;
        }
        if rec.left() != 0 { return Err("trailing record"); }
    }
    if region.left() != 0 { return Err("trailing batch"); }
    Ok(BatchInfo { base_offset: base, last_offset_delta: delta, record_count: count, leader_epoch })
}

 
/// Append-only Produce profile: nonempty contiguous offsets. The common
/// inspector already checks every relative offset is strictly increasing.
pub fn inspect_produce_magic2(bytes: &[u8]) -> Result<BatchInfo, &'static str> {
    let info = inspect_magic2(bytes)?;
    if info.record_count == 0 || i64::from(info.record_count) != i64::from(info.last_offset_delta) + 1 {
        return Err("noncontiguous Produce offsets");
    }
    Ok(info)
}
