///|
/// Pure-MoonBit Apache Parquet (`PAR1`) file reader & writer supporting:
/// - Physical types: `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY` (+ `UTF8` string logical type)
/// - Encodings: `PLAIN`, `RLE_DICTIONARY` / `PLAIN_DICTIONARY`, `RLE` definition levels
/// - Pages: `DATA_PAGE` (v1), `DATA_PAGE_V2` (v2), `DICTIONARY_PAGE`
/// - Multi-row-group files, true column projection (skips unread chunks), and `UNCOMPRESSED` codec.

///|
/// Parquet column physical/logical representation.
#derive(Debug, Eq)
pub(all) enum ParquetType {
  Boolean
  Int32
  Int64
  Float
  Double
  ByteArray
  Utf8
}

///|
fn ParquetType::physical_code(self : ParquetType) -> Int32 {
  match self {
    Boolean => 0
    Int32 => 1
    Int64 => 2
    Float => 4
    Double => 5
    ByteArray | Utf8 => 6
  }
}

///|
pub fn ParquetType::short_name(self : ParquetType) -> String {
  match self {
    Boolean => "bool"
    Int32 => "int32"
    Int64 => "int64"
    Float => "float32"
    Double => "float64"
    ByteArray => "binary"
    Utf8 => "utf8"
  }
}

///|
/// Typed column container storing optional nullable values.
#derive(Debug, Eq)
pub(all) enum ParquetColumn {
  BoolCol(Array[Bool?])
  Int32Col(Array[Int32?])
  Int64Col(Array[Int64?])
  FloatCol(Array[Double?])
  DoubleCol(Array[Double?])
  BinaryCol(Array[Bytes?])
  Utf8Col(Array[String?])
}

///|
pub fn ParquetColumn::length(self : ParquetColumn) -> Int32 {
  match self {
    BoolCol(a) => a.length()
    Int32Col(a) => a.length()
    Int64Col(a) => a.length()
    FloatCol(a) => a.length()
    DoubleCol(a) => a.length()
    BinaryCol(a) => a.length()
    Utf8Col(a) => a.length()
  }
}

///|
pub fn ParquetColumn::parquet_type(self : ParquetColumn) -> ParquetType {
  match self {
    BoolCol(_) => ParquetType::Boolean
    Int32Col(_) => ParquetType::Int32
    Int64Col(_) => ParquetType::Int64
    FloatCol(_) => ParquetType::Float
    DoubleCol(_) => ParquetType::Double
    BinaryCol(_) => ParquetType::ByteArray
    Utf8Col(_) => ParquetType::Utf8
  }
}

///|
pub fn ParquetColumn::null_count(self : ParquetColumn) -> Int32 {
  let mut c = 0
  match self {
    BoolCol(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    Int32Col(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    Int64Col(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    FloatCol(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    DoubleCol(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    BinaryCol(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
    Utf8Col(a) =>
      for x in a {
        if x is None {
          c += 1
        }
      }
  }
  c
}

///|
/// Named schema field in a Parquet table.
#derive(Debug, Eq)
pub struct ParquetField {
  name : String
  col_type : ParquetType
  nullable : Bool
}

///|
pub fn ParquetField::new(
  name : String,
  col_type : ParquetType,
  nullable~ : Bool = true,
) -> ParquetField {
  { name, col_type, nullable, }
}

///|
/// Decoded or in-memory Parquet table with schema, columns, row-group count, and metadata.
#derive(Debug, Eq)
pub struct ParquetTable {
  fields : Array[ParquetField]
  columns : Array[ParquetColumn]
  num_rows : Int32
  num_row_groups : Int32
  created_by : String
  key_value_metadata : Array[(String, String)]
}

///|
/// Construct a validated `ParquetTable` from `(name, ParquetColumn)` pairs.
pub fn ParquetTable::new(
  named_cols : Array[(String, ParquetColumn)],
  created_by~ : String = "moon_parquet 0.1.0",
  metadata~ : Array[(String, String)] = [],
) -> ParquetTable raise ParquetError {
  if named_cols.is_empty() {
    raise ParquetError::SchemaError("ParquetTable requires at least one column")
  }
  let n_rows = named_cols[0].1.length()
  let fields : Array[ParquetField] = Array(capacity=named_cols.length())
  let cols : Array[ParquetColumn] = Array(capacity=named_cols.length())
  for pair in named_cols {
    if pair.1.length() != n_rows {
      raise ParquetError::SchemaError(
        "Column '\{pair.0}' length \{pair.1.length()} != table rows \{n_rows}",
      )
    }
    fields.push(ParquetField::new(pair.0, pair.1.parquet_type(), nullable=true))
    cols.push(pair.1)
  }
  {
    fields,
    columns: cols,
    num_rows: n_rows,
    num_row_groups: 1,
    created_by,
    key_value_metadata: metadata,
  }
}

///|
pub fn ParquetTable::num_rows(self : ParquetTable) -> Int32 {
  self.num_rows
}

///|
pub fn ParquetTable::num_columns(self : ParquetTable) -> Int32 {
  self.columns.length()
}

///|
pub fn ParquetTable::fields(self : ParquetTable) -> Array[ParquetField] {
  self.fields
}

///|
pub fn ParquetTable::column(
  self : ParquetTable,
  name : String,
) -> ParquetColumn raise ParquetError {
  for i = 0; i < self.fields.length(); i = i + 1 {
    if self.fields[i].name == name {
      return self.columns[i]
    }
  }
  raise ParquetError::ColumnNotFound("Column not found: \{name}")
}

///|
/// Semantic equality between two `ParquetTable` instances (compares field names, types, rows, and values).
pub fn ParquetTable::equals_data(
  self : ParquetTable,
  other : ParquetTable,
) -> Bool {
  if self.num_rows != other.num_rows ||
    self.fields.length() != other.fields.length() {
    return false
  }
  for i = 0; i < self.fields.length(); i = i + 1 {
    if self.fields[i].name != other.fields[i].name ||
      self.fields[i].col_type != other.fields[i].col_type {
      return false
    }
    if self.columns[i] != other.columns[i] {
      return false
    }
  }
  true
}

// ---------------------------------------------------------------------------
// Internal Thrift Metadata Structures
// ---------------------------------------------------------------------------

///|
priv struct SchemaElemMeta {
  phys_type : Int32
  repetition : Int32
  name : String
  num_children : Int32
  converted_type : Int32
  has_string_logical : Bool
}

///|
priv struct ColChunkMeta {
  codec : Int32
  num_values : Int64
  data_page_offset : Int64
  dictionary_page_offset : Int64
}

///|
priv struct RowGroupMeta {
  columns : Array[ColChunkMeta]
}

///|
priv struct FileMeta {
  schema : Array[SchemaElemMeta]
  num_rows : Int64
  row_groups : Array[RowGroupMeta]
  kv_metadata : Array[(String, String)]
  created_by : String
}

///|
fn parse_schema_element(r : CompactReader) -> SchemaElemMeta raise ParquetError {
  r.begin_struct()
  let mut phys_type = -1
  let mut repetition = 0
  let mut name = ""
  let mut num_children = 0
  let mut converted_type = -1
  let mut has_string_logical = false
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          1 => phys_type = r.read_i32()
          3 => repetition = r.read_i32()
          4 => name = r.read_string()
          5 => num_children = r.read_i32()
          6 => converted_type = r.read_i32()
          10 => {
            // LogicalType union: field 1 = STRING (empty struct)
            r.begin_struct()
            while true {
              match r.read_field_header() {
                None => break
                Some((lfid, lft)) => {
                  if lfid == 1 {
                    has_string_logical = true
                  }
                  r.skip_value(lft)
                }
              }
            }
            r.end_struct()
          }
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  {
    phys_type,
    repetition,
    name,
    num_children,
    converted_type,
    has_string_logical,
  }
}

///|
fn parse_column_metadata(r : CompactReader) -> ColChunkMeta raise ParquetError {
  r.begin_struct()
  let mut codec = 0
  let mut num_values = 0L
  let mut data_page_offset = 0L
  let mut dictionary_page_offset = -1L
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          4 => codec = r.read_i32()
          5 => num_values = r.read_i64()
          9 => data_page_offset = r.read_i64()
          11 => dictionary_page_offset = r.read_i64()
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  { codec, num_values, data_page_offset, dictionary_page_offset, }
}

///|
fn parse_column_chunk(r : CompactReader) -> ColChunkMeta raise ParquetError {
  r.begin_struct()
  let mut meta : ColChunkMeta? = None
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          3 => meta = Some(parse_column_metadata(r))
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  match meta {
    Some(m) => m
    None =>
      raise ParquetError::InvalidFile("ColumnChunk missing ColumnMetaData")
  }
}

///|
fn parse_row_group(r : CompactReader) -> RowGroupMeta raise ParquetError {
  r.begin_struct()
  let columns : Array[ColChunkMeta] = []
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          1 => {
            let (_, len) = r.read_list_header()
            for _i = 0; _i < len; _i = _i + 1 {
              columns.push(parse_column_chunk(r))
            }
          }
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  { columns, }
}

///|
fn parse_file_metadata(buf : Bytes) -> FileMeta raise ParquetError {
  let r = CompactReader::new(buf)
  r.begin_struct()
  let schema : Array[SchemaElemMeta] = []
  let mut num_rows = 0L
  let row_groups : Array[RowGroupMeta] = []
  let kv_metadata : Array[(String, String)] = []
  let mut created_by = ""
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          2 => {
            let (_, len) = r.read_list_header()
            for _i = 0; _i < len; _i = _i + 1 {
              schema.push(parse_schema_element(r))
            }
          }
          3 => num_rows = r.read_i64()
          4 => {
            let (_, len) = r.read_list_header()
            for _i = 0; _i < len; _i = _i + 1 {
              row_groups.push(parse_row_group(r))
            }
          }
          5 => {
            let (_, len) = r.read_list_header()
            for _i = 0; _i < len; _i = _i + 1 {
              r.begin_struct()
              let mut k = ""
              let mut v = ""
              while true {
                match r.read_field_header() {
                  None => break
                  Some((kfid, kft)) =>
                    match kfid {
                      1 => k = r.read_string()
                      2 => v = r.read_string()
                      _ => r.skip_value(kft)
                    }
                }
              }
              r.end_struct()
              kv_metadata.push((k, v))
            }
          }
          6 => created_by = r.read_string()
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  { schema, num_rows, row_groups, kv_metadata, created_by, }
}

///|
priv struct PageHeaderMeta {
  page_type : Int32 // 0=DATA_PAGE, 2=DICTIONARY_PAGE, 3=DATA_PAGE_V2
  compressed_size : Int32
  num_values : Int32
  encoding : Int32 // 0=PLAIN, 2=PLAIN_DICTIONARY, 3=RLE, 8=RLE_DICTIONARY
  def_level_byte_len : Int32 // DataPageV2 only
  rep_level_byte_len : Int32 // DataPageV2 only
}

///|
fn parse_page_header(r : CompactReader) -> PageHeaderMeta raise ParquetError {
  r.begin_struct()
  let mut page_type = 0
  let mut compressed_size = 0
  let mut num_values = 0
  let mut encoding = 0
  let mut def_level_byte_len = 0
  let mut rep_level_byte_len = 0
  while true {
    match r.read_field_header() {
      None => break
      Some((fid, ftype)) =>
        match fid {
          1 => page_type = r.read_i32()
          3 => compressed_size = r.read_i32()
          5 => {
            // DataPageHeader (v1)
            r.begin_struct()
            while true {
              match r.read_field_header() {
                None => break
                Some((dfid, dft)) =>
                  match dfid {
                    1 => num_values = r.read_i32()
                    2 => encoding = r.read_i32()
                    _ => r.skip_value(dft)
                  }
              }
            }
            r.end_struct()
          }
          7 => {
            // DictionaryPageHeader
            r.begin_struct()
            while true {
              match r.read_field_header() {
                None => break
                Some((dfid, dft)) =>
                  match dfid {
                    1 => num_values = r.read_i32()
                    2 => encoding = r.read_i32()
                    _ => r.skip_value(dft)
                  }
              }
            }
            r.end_struct()
          }
          8 => {
            // DataPageHeaderV2
            r.begin_struct()
            while true {
              match r.read_field_header() {
                None => break
                Some((dfid, dft)) =>
                  match dfid {
                    1 => num_values = r.read_i32()
                    4 => encoding = r.read_i32()
                    5 => def_level_byte_len = r.read_i32()
                    6 => rep_level_byte_len = r.read_i32()
                    _ => r.skip_value(dft)
                  }
              }
            }
            r.end_struct()
          }
          _ => r.skip_value(ftype)
        }
    }
  }
  r.end_struct()
  {
    page_type,
    compressed_size,
    num_values,
    encoding,
    def_level_byte_len,
    rep_level_byte_len,
  }
}

// ---------------------------------------------------------------------------
// Column Chunk Decoding (PLAIN + RLE_DICTIONARY + DATA_PAGE v1 & v2)
// ---------------------------------------------------------------------------

///|
priv enum DictValues {
  DictInt32(Array[Int32])
  DictInt64(Array[Int64])
  DictFloat(Array[Double])
  DictDouble(Array[Double])
  DictBinary(Array[Bytes])
  DictUtf8(Array[String])
}

///|
fn decode_plain_values_raw(
  col_type : ParquetType,
  buf : Bytes,
  pos0 : Int32,
  count : Int32,
) -> DictValues raise ParquetError {
  match col_type {
    Int32 => {
      let out : Array[Int32] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        out.push(read_i32_le(buf, pos0 + i * 4))
      }
      DictValues::DictInt32(out)
    }
    Int64 => {
      let out : Array[Int64] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        out.push(read_i64_le(buf, pos0 + i * 8))
      }
      DictValues::DictInt64(out)
    }
    Float => {
      let out : Array[Double] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        out.push(read_f32_le(buf, pos0 + i * 4))
      }
      DictValues::DictFloat(out)
    }
    Double => {
      let out : Array[Double] = Array(capacity=count)
      for i = 0; i < count; i = i + 1 {
        out.push(read_f64_le(buf, pos0 + i * 8))
      }
      DictValues::DictDouble(out)
    }
    ByteArray => {
      let out : Array[Bytes] = Array(capacity=count)
      let mut p = pos0
      for _i = 0; _i < count; _i = _i + 1 {
        let len = read_i32_le(buf, p)
        p += 4
        if len < 0 || p + len > buf.length() {
          raise ParquetError::EncodingError("Truncated PLAIN byte_array")
        }
        out.push(buf[p:p + len].to_owned())
        p += len
      }
      DictValues::DictBinary(out)
    }
    Utf8 => {
      let out : Array[String] = Array(capacity=count)
      let mut p = pos0
      for _i = 0; _i < count; _i = _i + 1 {
        let len = read_i32_le(buf, p)
        p += 4
        if len < 0 || p + len > buf.length() {
          raise ParquetError::EncodingError("Truncated PLAIN utf8")
        }
        let s = @utf8.decode(buf[p:p + len]) catch {
          _ => raise ParquetError::EncodingError("Invalid UTF-8 in PLAIN page")
        }
        out.push(s)
        p += len
      }
      DictValues::DictUtf8(out)
    }
    Boolean =>
      raise ParquetError::UnsupportedFeature(
        "Dictionary encoding on BOOLEAN is not used",
      )
  }
}

///|
fn append_chunk_into_column(
  file_bytes : Bytes,
  chunk : ColChunkMeta,
  col_type : ParquetType,
  is_optional : Bool,
  dest : ParquetColumn,
) -> Unit raise ParquetError {
  if chunk.codec != 0 {
    raise ParquetError::UnsupportedFeature(
      "Compressed Parquet codec=\{chunk.codec} is unsupported in pure core (use UNCOMPRESSED / compression='NONE')",
    )
  }
  let mut pos = if chunk.dictionary_page_offset >= 0L &&
    chunk.dictionary_page_offset < chunk.data_page_offset {
    chunk.dictionary_page_offset.to_int()
  } else {
    chunk.data_page_offset.to_int()
  }
  let total_target = chunk.num_values.to_int()
  let mut values_read = 0
  let mut dict : DictValues? = None

  while values_read < total_target {
    if pos < 4 || pos >= file_bytes.length() {
      raise ParquetError::InvalidFile("Page offset \{pos} out of bounds")
    }
    let hr = CompactReader::new(file_bytes, start=pos)
    let ph = parse_page_header(hr)
    let payload_start = hr.position()
    let payload_end = payload_start + ph.compressed_size
    if payload_end > file_bytes.length() {
      raise ParquetError::InvalidFile("Truncated Parquet page payload")
    }
    pos = payload_end

    if ph.page_type == 2 {
      // DICTIONARY_PAGE
      dict = Some(
        decode_plain_values_raw(
          col_type,
          file_bytes,
          payload_start,
          ph.num_values,
        ),
      )
      continue
    }
    if ph.page_type != 0 && ph.page_type != 3 {
      continue
    }

    let n_vals = ph.num_values
    let mut val_pos = payload_start
    let def_levels : Array[Int32] = if is_optional {
      if ph.page_type == 0 {
        // DataPage v1: 4-byte LE byte length followed by RLE/Bit-Packed (bit_width = 1)
        let def_byte_len = read_i32_le(file_bytes, val_pos)
        val_pos += 4
        let dl = decode_rle_hybrid(
          file_bytes,
          val_pos,
          val_pos + def_byte_len,
          1,
          n_vals,
        )
        val_pos += def_byte_len
        dl
      } else {
        // DataPage v2: rep_levels (rep_level_byte_len), then def_levels (def_level_byte_len, NO 4-byte prefix!)
        val_pos += ph.rep_level_byte_len
        let dl = decode_rle_hybrid(
          file_bytes,
          val_pos,
          val_pos + ph.def_level_byte_len,
          1,
          n_vals,
        )
        val_pos += ph.def_level_byte_len
        dl
      }
    } else {
      Array::make(n_vals, 1)
    }

    let mut non_null = 0
    for lv in def_levels {
      if lv > 0 {
        non_null += 1
      }
    }

    if ph.encoding == 2 || ph.encoding == 8 {
      // PLAIN_DICTIONARY (2) / RLE_DICTIONARY (8)
      let dict_vals = match dict {
        Some(dv) => dv
        None =>
          raise ParquetError::EncodingError(
            "Dictionary-encoded page without prior DICTIONARY_PAGE",
          )
      }
      let indices : Array[Int32] = if non_null == 0 {
        []
      } else {
        if val_pos >= payload_end {
          raise ParquetError::EncodingError("Missing dictionary bit-width byte")
        }
        let bw = file_bytes[val_pos].to_int()
        decode_rle_hybrid(file_bytes, val_pos + 1, payload_end, bw, non_null)
      }
      let mut idx_cursor = 0
      match (dest, dict_vals) {
        (Int32Col(out), DictInt32(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        (Int64Col(out), DictInt64(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        (FloatCol(out), DictFloat(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        (DoubleCol(out), DictDouble(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        (BinaryCol(out), DictBinary(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        (Utf8Col(out), DictUtf8(d)) =>
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(d[indices[idx_cursor]]))
              idx_cursor += 1
            }
          }
        _ =>
          raise ParquetError::EncodingError(
            "Dictionary type mismatch while decoding column",
          )
      }
    } else if ph.encoding == 3 {
      // RLE encoding for BOOLEAN values (used by PyArrow/Parquet in DataPage v2!)
      match dest {
        BoolCol(out) => {
          let rle_vals : Array[Int32] = if non_null == 0 {
            []
          } else {
            let blen = read_i32_le(file_bytes, val_pos)
            decode_rle_hybrid(
              file_bytes,
              val_pos + 4,
              val_pos + 4 + blen,
              1,
              non_null,
            )
          }
          let mut c = 0
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(rle_vals[c] != 0))
              c += 1
            }
          }
        }
        _ =>
          raise ParquetError::UnsupportedFeature(
            "RLE value encoding only supported on BOOLEAN columns",
          )
      }
    } else if ph.encoding == 0 {
      // PLAIN encoding
      match dest {
        BoolCol(out) => {
          let (bools, _) = decode_plain_bools(file_bytes, val_pos, non_null)
          let mut c = 0
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(bools[c]))
              c += 1
            }
          }
        }
        Int32Col(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(read_i32_le(file_bytes, p)))
              p += 4
            }
          }
        }
        Int64Col(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(read_i64_le(file_bytes, p)))
              p += 8
            }
          }
        }
        FloatCol(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(read_f32_le(file_bytes, p)))
              p += 4
            }
          }
        }
        DoubleCol(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              out.push(Some(read_f64_le(file_bytes, p)))
              p += 8
            }
          }
        }
        BinaryCol(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              let len = read_i32_le(file_bytes, p)
              p += 4
              if len < 0 || p + len > payload_end {
                raise ParquetError::EncodingError(
                  "Truncated PLAIN binary value",
                )
              }
              out.push(Some(file_bytes[p:p + len].to_owned()))
              p += len
            }
          }
        }
        Utf8Col(out) => {
          let mut p = val_pos
          for lv in def_levels {
            if lv == 0 {
              out.push(None)
            } else {
              let len = read_i32_le(file_bytes, p)
              p += 4
              if len < 0 || p + len > payload_end {
                raise ParquetError::EncodingError("Truncated PLAIN utf8 value")
              }
              let s = @utf8.decode(file_bytes[p:p + len]) catch {
                _ =>
                  raise ParquetError::EncodingError(
                    "Invalid UTF-8 in PLAIN data page",
                  )
              }
              out.push(Some(s))
              p += len
            }
          }
        }
      }
    } else {
      raise ParquetError::UnsupportedFeature(
        "Unsupported Parquet page encoding=\{ph.encoding}",
      )
    }
    values_read += n_vals
  }
}

///|
fn resolve_parquet_type(se : SchemaElemMeta) -> ParquetType raise ParquetError {
  match se.phys_type {
    0 => ParquetType::Boolean
    1 => ParquetType::Int32
    2 => ParquetType::Int64
    4 => ParquetType::Float
    5 => ParquetType::Double
    6 =>
      if se.converted_type == 0 || se.has_string_logical {
        ParquetType::Utf8
      } else {
        ParquetType::ByteArray
      }
    _ =>
      raise ParquetError::UnsupportedFeature(
        "Unsupported Parquet physical type=\{se.phys_type} for '\{se.name}'",
      )
  }
}

///|
fn empty_col_for_type(t : ParquetType) -> ParquetColumn {
  match t {
    Boolean => ParquetColumn::BoolCol([])
    Int32 => ParquetColumn::Int32Col([])
    Int64 => ParquetColumn::Int64Col([])
    Float => ParquetColumn::FloatCol([])
    Double => ParquetColumn::DoubleCol([])
    ByteArray => ParquetColumn::BinaryCol([])
    Utf8 => ParquetColumn::Utf8Col([])
  }
}

///|
/// Decode an Apache Parquet (`PAR1`) binary file into a `ParquetTable`.
/// Pass `columns=Some(["colA", "colB"])` to perform true Parquet column projection (skips unread chunks!).
pub fn read_parquet(
  data : Bytes,
  columns~ : Array[String]? = None,
) -> ParquetTable raise ParquetError {
  if data.length() < 12 {
    raise ParquetError::InvalidFile(
      "Parquet file too short (\{data.length()} bytes)",
    )
  }
  let magic = b"PAR1"
  for i = 0; i < 4; i = i + 1 {
    if data[i] != magic[i] || data[data.length() - 4 + i] != magic[i] {
      raise ParquetError::InvalidFile("Invalid PAR1 magic header or footer")
    }
  }
  let footer_len = read_i32_le(data, data.length() - 8)
  let footer_start = data.length() - 8 - footer_len
  if footer_len <= 0 || footer_start < 4 {
    raise ParquetError::InvalidFile(
      "Invalid Parquet footer length: \{footer_len}",
    )
  }
  let footer_bytes = data[footer_start:footer_start + footer_len].to_owned()
  let meta = parse_file_metadata(footer_bytes)
  if meta.schema.length() < 2 {
    raise ParquetError::SchemaError("Parquet schema has no leaf columns")
  }
  // Leaf schema elements start after root schema element (flat schema)
  let leaf_elems : Array[SchemaElemMeta] = []
  for i = 1; i < meta.schema.length(); i = i + 1 {
    if meta.schema[i].num_children == 0 {
      leaf_elems.push(meta.schema[i])
    }
  }

  let selected_indices : Array[Int32] = match columns {
    None => {
      let all : Array[Int32] = Array(capacity=leaf_elems.length())
      for i = 0; i < leaf_elems.length(); i = i + 1 {
        all.push(i)
      }
      all
    }
    Some(wanted) => {
      let idxs : Array[Int32] = Array(capacity=wanted.length())
      for name in wanted {
        let mut found = -1
        for i = 0; i < leaf_elems.length(); i = i + 1 {
          if leaf_elems[i].name == name {
            found = i
            break
          }
        }
        if found < 0 {
          raise ParquetError::ColumnNotFound(
            "Column not found in Parquet: \{name}",
          )
        }
        idxs.push(found)
      }
      idxs
    }
  }

  let out_fields : Array[ParquetField] = Array(
    capacity=selected_indices.length(),
  )
  let out_cols : Array[ParquetColumn] = Array(
    capacity=selected_indices.length(),
  )
  for idx in selected_indices {
    let se = leaf_elems[idx]
    let pt = resolve_parquet_type(se)
    out_fields.push(ParquetField::new(se.name, pt, nullable=se.repetition == 1))
    out_cols.push(empty_col_for_type(pt))
  }

  for rg in meta.row_groups {
    for out_i = 0; out_i < selected_indices.length(); out_i = out_i + 1 {
      let col_idx = selected_indices[out_i]
      if col_idx >= rg.columns.length() {
        raise ParquetError::InvalidFile(
          "RowGroup missing column chunk \{col_idx}",
        )
      }
      let se = leaf_elems[col_idx]
      let chunk = rg.columns[col_idx]
      append_chunk_into_column(
        data,
        chunk,
        out_fields[out_i].col_type,
        se.repetition == 1,
        out_cols[out_i],
      )
    }
  }

  {
    fields: out_fields,
    columns: out_cols,
    num_rows: meta.num_rows.to_int(),
    num_row_groups: meta.row_groups.length(),
    created_by: meta.created_by,
    key_value_metadata: meta.kv_metadata,
  }
}

// ---------------------------------------------------------------------------
// Parquet Writer (Multi-Row-Group PAR1 + DataPage v1 + PLAIN + RLE Def Levels)
// ---------------------------------------------------------------------------

///|
fn encode_column_slice_page(
  col : ParquetColumn,
  start : Int32,
  length : Int32,
) -> (Bytes, Int32) {
  let valid : Array[Bool] = Array(capacity=length)
  let val_buf = Buffer()
  let mut null_cnt = 0

  match col {
    BoolCol(arr) => {
      let non_null_vals : Array[Bool] = []
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(v) => {
            valid.push(true)
            non_null_vals.push(v)
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
      val_buf.write_bytesview(encode_plain_bools(non_null_vals)[:])
    }
    Int32Col(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(v) => {
            valid.push(true)
            val_buf.write_int_le(v)
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
    Int64Col(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(v) => {
            valid.push(true)
            val_buf.write_int64_le(v)
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
    FloatCol(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(v) => {
            valid.push(true)
            val_buf.write_float_le(Float::from_double(v))
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
    DoubleCol(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(v) => {
            valid.push(true)
            val_buf.write_double_le(v)
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
    BinaryCol(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(b) => {
            valid.push(true)
            val_buf.write_int_le(b.length())
            val_buf.write_bytesview(b[:])
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
    Utf8Col(arr) =>
      for i = start; i < start + length; i = i + 1 {
        match arr[i] {
          Some(s) => {
            valid.push(true)
            let b = @utf8.encode(s)
            val_buf.write_int_le(b.length())
            val_buf.write_bytesview(b[:])
          }
          None => {
            valid.push(false)
            null_cnt += 1
          }
        }
      }
  }

  let def_bytes = encode_def_levels_v1(valid)
  let val_bytes = val_buf.to_bytes()
  let payload = Buffer(capacity=def_bytes.length() + val_bytes.length())
  payload.write_bytesview(def_bytes[:])
  payload.write_bytesview(val_bytes[:])
  let payload_bytes = payload.to_bytes()

  // Thrift PageHeader (DATA_PAGE = 0)
  let pw = CompactWriter::new()
  pw.begin_struct()
  pw.write_field_i32(1, 0) // DATA_PAGE
  pw.write_field_i32(2, payload_bytes.length()) // uncompressed_page_size
  pw.write_field_i32(3, payload_bytes.length()) // compressed_page_size
  pw.write_field_header(5, 12) // DataPageHeader struct
  pw.begin_struct()
  pw.write_field_i32(1, length) // num_values
  pw.write_field_i32(2, 0) // encoding = PLAIN
  pw.write_field_i32(3, 3) // definition_level_encoding = RLE
  pw.write_field_i32(4, 3) // repetition_level_encoding = RLE
  pw.end_struct()
  pw.end_struct()
  let header_bytes = pw.to_bytes()

  let page_out = Buffer(capacity=header_bytes.length() + payload_bytes.length())
  page_out.write_bytesview(header_bytes[:])
  page_out.write_bytesview(payload_bytes[:])
  (page_out.to_bytes(), null_cnt)
}

///|
/// Serialize a `ParquetTable` to a standard Apache Parquet (`PAR1`) binary byte payload
/// compatible with Python `pyarrow.parquet`, DuckDB, Polars, and Spark.
pub fn write_parquet(
  table : ParquetTable,
  row_group_size~ : Int32 = 65536,
) -> Bytes raise ParquetError {
  if row_group_size <= 0 {
    raise ParquetError::SchemaError("row_group_size must be > 0")
  }
  let out = Buffer(capacity=1024)
  out.write_bytesview(b"PAR1"[:])

  // Partition into row groups (if 0 rows, emit 0 row groups per Parquet spec)
  let rg_records : Array[(Int32, Array[(Int64, Int64, Int32)])] = []
  let mut row_start = 0
  while row_start < table.num_rows {
    let rg_rows = if row_start + row_group_size <= table.num_rows {
      row_group_size
    } else {
      table.num_rows - row_start
    }
    let chunk_recs : Array[(Int64, Int64, Int32)] = Array(
      capacity=table.columns.length(),
    )
    for col in table.columns {
      let page_off = out.length().to_int64()
      let (page_bytes, null_cnt) = encode_column_slice_page(
        col, row_start, rg_rows,
      )
      out.write_bytesview(page_bytes[:])
      chunk_recs.push((page_off, page_bytes.length().to_int64(), null_cnt))
    }
    rg_records.push((rg_rows, chunk_recs))
    row_start += rg_rows
  }

  // Serialize Thrift Compact FileMetaData
  let fw = CompactWriter::new(capacity=512)
  fw.begin_struct()
  fw.write_field_i32(1, 2) // version = 2

  // 2: schema list [root, leaf_0, ..., leaf_{k-1}]
  fw.write_field_header(2, 9)
  fw.write_list_header(12, 1 + table.fields.length())
  // Root SchemaElement
  fw.begin_struct()
  fw.write_field_string(4, "schema")
  fw.write_field_i32(5, table.fields.length())
  fw.end_struct()
  // Leaf SchemaElements
  for f in table.fields {
    fw.begin_struct()
    fw.write_field_i32(1, f.col_type.physical_code())
    fw.write_field_i32(3, 1) // OPTIONAL
    fw.write_field_string(4, f.name)
    match f.col_type {
      Utf8 => {
        fw.write_field_i32(6, 0) // ConvertedType::UTF8 = 0
        fw.write_field_header(10, 12) // LogicalType::STRING (field 1)
        fw.begin_struct()
        fw.write_field_header(1, 12)
        fw.begin_struct()
        fw.end_struct()
        fw.end_struct()
      }
      _ => ()
    }
    fw.end_struct()
  }

  // 3: num_rows
  fw.write_field_i64(3, table.num_rows.to_int64())

  // 4: row_groups
  fw.write_field_header(4, 9)
  fw.write_list_header(12, rg_records.length())
  for rg_rec in rg_records {
    let (rg_rows, chunk_recs) = rg_rec
    let mut total_rg_bytes = 0L
    for cr in chunk_recs {
      total_rg_bytes += cr.1
    }
    fw.begin_struct()
    // 1: columns list
    fw.write_field_header(1, 9)
    fw.write_list_header(12, chunk_recs.length())
    for c = 0; c < chunk_recs.length(); c = c + 1 {
      let (page_off, page_len, null_cnt) = chunk_recs[c]
      let f = table.fields[c]
      fw.begin_struct()
      fw.write_field_i64(2, page_off) // file_offset
      // 3: ColumnMetaData
      fw.write_field_header(3, 12)
      fw.begin_struct()
      fw.write_field_i32(1, f.col_type.physical_code())
      // 2: encodings [PLAIN(0), RLE(3)]
      fw.write_field_header(2, 9)
      fw.write_list_header(5, 2)
      fw.write_i32(0)
      fw.write_i32(3)
      // 3: path_in_schema
      fw.write_field_header(3, 9)
      fw.write_list_header(8, 1)
      fw.write_string(f.name)
      fw.write_field_i32(4, 0) // UNCOMPRESSED
      fw.write_field_i64(5, rg_rows.to_int64())
      fw.write_field_i64(6, page_len)
      fw.write_field_i64(7, page_len)
      fw.write_field_i64(9, page_off)
      // 12: statistics (null_count)
      fw.write_field_header(12, 12)
      fw.begin_struct()
      fw.write_field_i64(3, null_cnt.to_int64())
      fw.end_struct()
      fw.end_struct()
      fw.end_struct()
    }
    fw.write_field_i64(2, total_rg_bytes)
    fw.write_field_i64(3, rg_rows.to_int64())
    fw.end_struct()
  }

  // 5: key_value_metadata
  if !table.key_value_metadata.is_empty() {
    fw.write_field_header(5, 9)
    fw.write_list_header(12, table.key_value_metadata.length())
    for kv in table.key_value_metadata {
      fw.begin_struct()
      fw.write_field_string(1, kv.0)
      fw.write_field_string(2, kv.1)
      fw.end_struct()
    }
  }

  // 6: created_by
  fw.write_field_string(6, table.created_by)
  fw.end_struct()

  let footer_bytes = fw.to_bytes()
  out.write_bytesview(footer_bytes[:])
  out.write_int_le(footer_bytes.length())
  out.write_bytesview(b"PAR1"[:])
  out.to_bytes()
}
