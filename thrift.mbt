///|
/// Zero-dependency Apache Thrift Compact Protocol (TCompactProtocol) binary reader & writer
/// for Apache Parquet `FileMetaData` and `PageHeader` structures.
///
/// Compact type IDs (TCompactProtocol spec):
///   0=STOP, 1=BOOL_TRUE, 2=BOOL_FALSE, 3=BYTE, 4=I16, 5=I32, 6=I64,
///   7=DOUBLE, 8=BINARY/STRING, 9=LIST, 10=SET, 11=MAP, 12=STRUCT

///|
priv struct CompactReader {
  buf : Bytes
  mut pos : Int32
  last_field_stack : Array[Int32]
  mut last_field : Int32
}

///|
fn CompactReader::new(buf : Bytes, start~ : Int32 = 0) -> CompactReader {
  { buf, pos: start, last_field_stack: [], last_field: 0, }
}

///|
fn CompactReader::position(self : CompactReader) -> Int32 {
  self.pos
}

///|
fn CompactReader::read_byte(self : CompactReader) -> Int32 raise ParquetError {
  if self.pos >= self.buf.length() {
    raise ParquetError::ThriftError("Unexpected EOF at offset \{self.pos}")
  }
  let b = self.buf[self.pos].to_int()
  self.pos += 1
  b
}

///|
fn CompactReader::read_varint_u64(
  self : CompactReader,
) -> UInt64 raise ParquetError {
  let mut result = 0UL
  let mut shift = 0
  while true {
    if shift > 63 {
      raise ParquetError::ThriftError("Varint overflow at \{self.pos}")
    }
    let b = self.read_byte()
    result = result | ((b & 0x7F).to_uint64() << shift)
    if (b & 0x80) == 0 {
      break
    }
    shift += 7
  }
  result
}

///|
fn CompactReader::read_varint_i32(
  self : CompactReader,
) -> Int32 raise ParquetError {
  self.read_varint_u64().to_int()
}

///|
fn zigzag_decode_i32(n : UInt32) -> Int32 {
  ((n >> 1) ^ (0U - (n & 1U))).reinterpret_as_int()
}

///|
fn zigzag_decode_i64(n : UInt64) -> Int64 {
  ((n >> 1) ^ (0UL - (n & 1UL))).reinterpret_as_int64()
}

///|
fn CompactReader::read_i16(self : CompactReader) -> Int32 raise ParquetError {
  zigzag_decode_i32(self.read_varint_u64().to_uint())
}

///|
fn CompactReader::read_i32(self : CompactReader) -> Int32 raise ParquetError {
  zigzag_decode_i32(self.read_varint_u64().to_uint())
}

///|
fn CompactReader::read_i64(self : CompactReader) -> Int64 raise ParquetError {
  zigzag_decode_i64(self.read_varint_u64())
}

///|
fn CompactReader::read_double(
  self : CompactReader,
) -> Double raise ParquetError {
  if self.pos + 8 > self.buf.length() {
    raise ParquetError::ThriftError("Truncated Thrift double at \{self.pos}")
  }
  let mut acc = 0L
  for i = 0; i < 8; i = i + 1 {
    acc = acc | (self.buf[self.pos + i].to_int64() << (i * 8))
  }
  self.pos += 8
  acc.reinterpret_as_double()
}

///|
fn CompactReader::read_binary(self : CompactReader) -> Bytes raise ParquetError {
  let len = self.read_varint_i32()
  if len < 0 || self.pos + len > self.buf.length() {
    raise ParquetError::ThriftError(
      "Thrift binary len \{len} out of bounds at \{self.pos}",
    )
  }
  let out = self.buf[self.pos:self.pos + len].to_owned()
  self.pos += len
  out
}

///|
fn CompactReader::read_string(
  self : CompactReader,
) -> String raise ParquetError {
  let b = self.read_binary()
  @utf8.decode(b[:]) catch {
    _ => raise ParquetError::ThriftError("Invalid UTF-8 string in Thrift")
  }
}

///|
fn CompactReader::begin_struct(self : CompactReader) -> Unit {
  self.last_field_stack.push(self.last_field)
  self.last_field = 0
}

///|
fn CompactReader::end_struct(self : CompactReader) -> Unit {
  self.last_field = match self.last_field_stack.pop() {
    Some(prev) => prev
    None => 0
  }
}

///|
/// Read next field header in a struct. Returns `(field_id, compact_type_id)` or `None` on STOP (`0x00`).
fn CompactReader::read_field_header(
  self : CompactReader,
) -> (Int32, Int32)? raise ParquetError {
  let b = self.read_byte()
  if b == 0 {
    return None
  }
  let ftype = b & 0x0F
  let delta = (b >> 4) & 0x0F
  let fid = if delta == 0 { self.read_i16() } else { self.last_field + delta }
  self.last_field = fid
  Some((fid, ftype))
}

///|
/// Read list/set header returning `(elem_compact_type, length)`.
fn CompactReader::read_list_header(
  self : CompactReader,
) -> (Int32, Int32) raise ParquetError {
  let b = self.read_byte()
  let size_nibble = (b >> 4) & 0x0F
  let elem_type = b & 0x0F
  let len = if size_nibble == 15 { self.read_varint_i32() } else { size_nibble }
  if len < 0 {
    raise ParquetError::ThriftError("Negative Thrift list length: \{len}")
  }
  (elem_type, len)
}

///|
/// Recursively skip any Thrift Compact value of type `ctype` (guarantees forward compatibility!).
fn CompactReader::skip_value(
  self : CompactReader,
  ctype : Int32,
  depth~ : Int32 = 0,
) -> Unit raise ParquetError {
  if depth > 32 {
    raise ParquetError::ThriftError("Thrift nesting depth exceeded")
  }
  match ctype {
    1 | 2 => () // inline bool inside struct
    3 => {
      let _ = self.read_byte()
    }
    4 => {
      let _ = self.read_i16()
    }
    5 => {
      let _ = self.read_i32()
    }
    6 => {
      let _ = self.read_i64()
    }
    7 => {
      let _ = self.read_double()
    }
    8 => {
      let _ = self.read_binary()
    }
    9 | 10 => {
      let (et, len) = self.read_list_header()
      for _i = 0; _i < len; _i = _i + 1 {
        if et == 1 || et == 2 {
          let _ = self.read_byte()
        } else {
          self.skip_value(et, depth=depth + 1)
        }
      }
    }
    11 => {
      let sz = self.read_varint_i32()
      if sz > 0 {
        let kv = self.read_byte()
        let kt = (kv >> 4) & 0x0F
        let vt = kv & 0x0F
        for _i = 0; _i < sz; _i = _i + 1 {
          if kt == 1 || kt == 2 {
            let _ = self.read_byte()
          } else {
            self.skip_value(kt, depth=depth + 1)
          }
          if vt == 1 || vt == 2 {
            let _ = self.read_byte()
          } else {
            self.skip_value(vt, depth=depth + 1)
          }
        }
      }
    }
    12 => {
      self.begin_struct()
      while true {
        match self.read_field_header() {
          None => break
          Some((_, ft)) => self.skip_value(ft, depth=depth + 1)
        }
      }
      self.end_struct()
    }
    _ =>
      raise ParquetError::ThriftError("Unknown Thrift compact type: \{ctype}")
  }
}

// ---------------------------------------------------------------------------
// Compact Protocol Writer
// ---------------------------------------------------------------------------

///|
priv struct CompactWriter {
  buf : Buffer
  last_field_stack : Array[Int32]
  mut last_field : Int32
}

///|
fn CompactWriter::new(capacity~ : Int32 = 256) -> CompactWriter {
  { buf: Buffer(capacity~), last_field_stack: [], last_field: 0, }
}

///|
fn CompactWriter::to_bytes(self : CompactWriter) -> Bytes {
  self.buf.to_bytes()
}

///|
fn CompactWriter::write_varint_u64(self : CompactWriter, v0 : UInt64) -> Unit {
  let mut v = v0
  while true {
    if (v & 0xFFFFFFFFFFFFFF80UL) == 0UL {
      self.buf.write_byte(v.to_int().to_byte())
      break
    } else {
      self.buf.write_byte(((v.to_int() & 0x7F) | 0x80).to_byte())
      v = v >> 7
    }
  }
}

///|
fn zigzag_encode_i32(v : Int32) -> UInt64 {
  let u = ((v << 1) ^ (v >> 31)).reinterpret_as_uint()
  u.to_uint64()
}

///|
fn zigzag_encode_i64(v : Int64) -> UInt64 {
  ((v << 1) ^ (v >> 63)).reinterpret_as_uint64()
}

///|
fn CompactWriter::write_i16(self : CompactWriter, v : Int32) -> Unit {
  self.write_varint_u64(zigzag_encode_i32(v))
}

///|
fn CompactWriter::write_i32(self : CompactWriter, v : Int32) -> Unit {
  self.write_varint_u64(zigzag_encode_i32(v))
}

///|
fn CompactWriter::write_i64(self : CompactWriter, v : Int64) -> Unit {
  self.write_varint_u64(zigzag_encode_i64(v))
}

///|
fn CompactWriter::write_binary(self : CompactWriter, b : Bytes) -> Unit {
  self.write_varint_u64(b.length().to_uint64())
  self.buf.write_bytesview(b[:])
}

///|
fn CompactWriter::write_string(self : CompactWriter, s : String) -> Unit {
  self.write_binary(@utf8.encode(s))
}

///|
fn CompactWriter::begin_struct(self : CompactWriter) -> Unit {
  self.last_field_stack.push(self.last_field)
  self.last_field = 0
}

///|
fn CompactWriter::end_struct(self : CompactWriter) -> Unit {
  self.buf.write_byte(b'\x00') // STOP
  self.last_field = match self.last_field_stack.pop() {
    Some(prev) => prev
    None => 0
  }
}

///|
fn CompactWriter::write_field_header(
  self : CompactWriter,
  fid : Int32,
  ctype : Int32,
) -> Unit {
  let delta = fid - self.last_field
  if delta > 0 && delta <= 15 {
    self.buf.write_byte(((delta << 4) | (ctype & 0x0F)).to_byte())
  } else {
    self.buf.write_byte((ctype & 0x0F).to_byte())
    self.write_i16(fid)
  }
  self.last_field = fid
}

///|
fn CompactWriter::write_field_i32(
  self : CompactWriter,
  fid : Int32,
  v : Int32,
) -> Unit {
  self.write_field_header(fid, 5)
  self.write_i32(v)
}

///|
fn CompactWriter::write_field_i64(
  self : CompactWriter,
  fid : Int32,
  v : Int64,
) -> Unit {
  self.write_field_header(fid, 6)
  self.write_i64(v)
}

///|
fn CompactWriter::write_field_string(
  self : CompactWriter,
  fid : Int32,
  s : String,
) -> Unit {
  self.write_field_header(fid, 8)
  self.write_string(s)
}

///|
fn CompactWriter::write_list_header(
  self : CompactWriter,
  elem_type : Int32,
  len : Int32,
) -> Unit {
  if len < 15 {
    self.buf.write_byte(((len << 4) | (elem_type & 0x0F)).to_byte())
  } else {
    self.buf.write_byte((0xF0 | (elem_type & 0x0F)).to_byte())
    self.write_varint_u64(len.to_uint64())
  }
}
