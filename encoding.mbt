///|
/// Apache Parquet physical data encodings:
/// - **RLE / Bit-Packed Hybrid** encoder & decoder (for Definition Levels & Dictionary Indices)
/// - **PLAIN** encoder & decoder for BOOLEAN, INT32, INT64, FLOAT, DOUBLE, BYTE_ARRAY

///|
pub fn read_i32_le(buf : Bytes, pos : Int32) -> Int32 raise ParquetError {
  if pos < 0 || pos + 4 > buf.length() {
    raise ParquetError::EncodingError("Truncated i32 at offset \{pos}")
  }
  buf[pos].to_int() |
  (buf[pos + 1].to_int() << 8) |
  (buf[pos + 2].to_int() << 16) |
  (buf[pos + 3].to_int() << 24)
}

///|
pub fn read_i64_le(buf : Bytes, pos : Int32) -> Int64 raise ParquetError {
  if pos < 0 || pos + 8 > buf.length() {
    raise ParquetError::EncodingError("Truncated i64 at offset \{pos}")
  }
  let mut acc = 0L
  for i = 0; i < 8; i = i + 1 {
    acc = acc | (buf[pos + i].to_int64() << (i * 8))
  }
  acc
}

///|
pub fn read_f32_le(buf : Bytes, pos : Int32) -> Double raise ParquetError {
  let bits = read_i32_le(buf, pos).reinterpret_as_uint()
  Float::reinterpret_from_uint(bits).to_double()
}

///|
pub fn read_f64_le(buf : Bytes, pos : Int32) -> Double raise ParquetError {
  read_i64_le(buf, pos).reinterpret_as_double()
}

///|
fn read_uleb128(buf : Bytes, pos0 : Int32) -> (Int32, Int32) raise ParquetError {
  let mut pos = pos0
  let mut result = 0
  let mut shift = 0
  while true {
    if pos >= buf.length() || shift > 28 {
      raise ParquetError::EncodingError("Truncated/overflow ULEB128 at \{pos}")
    }
    let b = buf[pos].to_int()
    pos += 1
    result = result | ((b & 0x7F) << shift)
    if (b & 0x80) == 0 {
      break
    }
    shift += 7
  }
  (result, pos)
}

///|
fn write_uleb128(out : Buffer, v0 : Int32) -> Unit {
  let mut v = v0
  while true {
    if (v & -128) == 0 {
      out.write_byte(v.to_byte())
      break
    } else {
      out.write_byte(((v & 0x7F) | 0x80).to_byte())
      v = (v.reinterpret_as_uint() >> 7).reinterpret_as_int()
    }
  }
}

///|
/// Decode `count` unsigned integers using Parquet's RLE / Bit-Packed Hybrid encoding
/// with fixed `bit_width` (`0..32`) starting at `pos0` inside `buf[pos0 : end_pos]`.
pub fn decode_rle_hybrid(
  buf : Bytes,
  pos0 : Int32,
  end_pos : Int32,
  bit_width : Int32,
  count : Int32,
) -> Array[Int32] raise ParquetError {
  let out : Array[Int32] = Array(capacity=count)
  if count == 0 {
    return out
  }
  if bit_width == 0 {
    for _i = 0; _i < count; _i = _i + 1 {
      out.push(0)
    }
    return out
  }
  if bit_width < 0 || bit_width > 32 {
    raise ParquetError::EncodingError("Invalid RLE bit_width: \{bit_width}")
  }
  let byte_width = (bit_width + 7) >> 3
  let mask : UInt64 = if bit_width == 32 {
    0xFFFFFFFFUL
  } else {
    (1UL << bit_width) - 1UL
  }
  let mut pos = pos0
  while out.length() < count {
    if pos >= end_pos {
      raise ParquetError::EncodingError(
        "Truncated RLE/Bit-Packed stream: decoded \{out.length()}/\{count}",
      )
    }
    let (header, next_pos) = read_uleb128(buf, pos)
    pos = next_pos
    if (header & 1) == 0 {
      // RLE run: count = header >> 1, followed by `byte_width` LE bytes
      let run_len = (header.reinterpret_as_uint() >> 1).reinterpret_as_int()
      if pos + byte_width > end_pos {
        raise ParquetError::EncodingError("Truncated RLE value bytes")
      }
      let mut val = 0
      for b = 0; b < byte_width; b = b + 1 {
        val = val | (buf[pos + b].to_int() << (b * 8))
      }
      pos += byte_width
      let take = if out.length() + run_len <= count {
        run_len
      } else {
        count - out.length()
      }
      for _i = 0; _i < take; _i = _i + 1 {
        out.push(val)
      }
    } else {
      // Bit-packed run: (header >> 1) * 8 values packed LSB-first at `bit_width` bits each
      let groups = (header.reinterpret_as_uint() >> 1).reinterpret_as_int()
      let total_vals = groups * 8
      let total_bytes = groups * bit_width
      if pos + total_bytes > end_pos {
        raise ParquetError::EncodingError(
          "Truncated bit-packed run: need \{total_bytes}B at \{pos}",
        )
      }
      let mut bit_buf = 0UL
      let mut bits_in_buf = 0
      let mut byte_cursor = pos
      let run_end = pos + total_bytes
      for _i = 0; _i < total_vals; _i = _i + 1 {
        while bits_in_buf < bit_width && byte_cursor < run_end {
          bit_buf = bit_buf | (buf[byte_cursor].to_uint64() << bits_in_buf)
          byte_cursor += 1
          bits_in_buf += 8
        }
        let v = (bit_buf & mask).to_int()
        bit_buf = bit_buf >> bit_width
        bits_in_buf -= bit_width
        if out.length() < count {
          out.push(v)
        }
      }
      pos = run_end
    }
  }
  out
}

///|
/// Encode 1-bit definition levels (`0` = null, `1` = valid) using Parquet RLE Hybrid
/// prefixed with its 4-byte LE byte length (DataPage v1 wire layout).
pub fn encode_def_levels_v1(valid : Array[Bool]) -> Bytes {
  let rle_body = Buffer()
  let n = valid.length()
  let mut i = 0
  while i < n {
    let val = valid[i]
    let mut run = 1
    while i + run < n && valid[i + run] == val {
      run += 1
    }
    write_uleb128(rle_body, run << 1)
    rle_body.write_byte(if val { b'\x01' } else { b'\x00' })
    i += run
  }
  let body_bytes = rle_body.to_bytes()
  let out = Buffer(capacity=4 + body_bytes.length())
  out.write_int_le(body_bytes.length())
  out.write_bytesview(body_bytes[:])
  out.to_bytes()
}

///|
/// Encode booleans using Parquet PLAIN LSB-first bit packing.
pub fn encode_plain_bools(vals : Array[Bool]) -> Bytes {
  let n = vals.length()
  let byte_len = (n + 7) >> 3
  let arr = FixedArray::make(byte_len, b'\x00')
  for i = 0; i < n; i = i + 1 {
    if vals[i] {
      let idx = i >> 3
      arr[idx] = (arr[idx].to_int() | (1 << (i & 7))).to_byte()
    }
  }
  Bytes::from_array(arr[:])
}

///|
/// Decode `count` PLAIN LSB-packed booleans from `buf` starting at `pos`.
pub fn decode_plain_bools(
  buf : Bytes,
  pos : Int32,
  count : Int32,
) -> (Array[Bool], Int32) raise ParquetError {
  let needed = (count + 7) >> 3
  if pos + needed > buf.length() {
    raise ParquetError::EncodingError("Truncated PLAIN bools buffer")
  }
  let out : Array[Bool] = Array(capacity=count)
  for i = 0; i < count; i = i + 1 {
    let b = buf[pos + (i >> 3)].to_int()
    out.push(((b >> (i & 7)) & 1) == 1)
  }
  (out, pos + needed)
}
