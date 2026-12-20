# moon_parquet

**Pure-MoonBit Apache Parquet (`PAR1`) Columnar File Reader & Writer with Zero-Dependency Apache Thrift Compact Protocol, PLAIN / RLE-BitPacked Hybrid / Dictionary Encodings, and Column Projection.**

[![Apache-2.0 License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

`moon_parquet` implements the [Apache Parquet binary storage specification](https://parquet.apache.org/docs/file-format/) natively in MoonBit (`v1.0.0-rc1`) with **zero external dependencies in the core library**, compiling cleanly across all four MoonBit targets (`wasm`, `wasm-gc`, `js`, `native`) and differentially verified byte-for-byte against official Python **`pyarrow.parquet` (PyArrow 26.0.1)**.

> 中文文档见 [README_ZH.md](README_ZH.md) · 项目立项与设计边界见 [PROPOSAL_CN.md](PROPOSAL_CN.md)

## Features

- **Zero-Dependency Apache Thrift Compact Protocol (`thrift.mbt`)**:
  - ULEB128 varints, ZigZag `i16`/`i32`/`i64`, compact field delta headers, nested structs/lists, UTF-8 strings, and recursive `skip_value` for full forward compatibility with PyArrow, DuckDB, Polars, and Spark footers
- **Parquet Encodings & Page Formats (`encoding.mbt`, `parquet.mbt`)**:
  - **PLAIN** encoding/decoding across `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY`, and `UTF8` (`LogicalType::STRING`)
  - **RLE / Bit-Packed Hybrid** encoder & decoder (arbitrary bit-width `0..32`) for optional null definition levels & dictionary indices
  - **Dictionary Decoding (`DICTIONARY_PAGE` + `RLE_DICTIONARY` / `PLAIN_DICTIONARY`)**: reads default PyArrow/DuckDB/Polars uncompressed Parquet files out of the box!
  - Supports both **`DATA_PAGE` (v1)** and **`DATA_PAGE_V2` (v2)**, multi-row-group files, and **true Parquet column projection** (`columns=Some(["a", "b"])` skips unread column chunks completely)

## Quick Start

```moonbit nocheck
///|
test "readme quickstart" {
  let tbl = @moon_parquet.ParquetTable::new([
    ("id", @moon_parquet.ParquetColumn::Int64Col([Some(1L), None, Some(3L)])),
    (
      "city",
      @moon_parquet.ParquetColumn::Utf8Col([Some("EU"), Some("深圳"), None]),
    ),
  ])
  let bytes = @moon_parquet.write_parquet(tbl, row_group_size=2)
  let reloaded = @moon_parquet.read_parquet(bytes)
  assert_true(tbl.equals_data(reloaded))
}
```

## Verification & Differential Testing

```bash
moon check --deny-warn
moon test --target all
moon run cmd/main -- demo
python3 scripts/diff_test_pyarrow_parquet.py
```

## Scope Boundaries (v0.1.0)

- **Included**: `UNCOMPRESSED` Parquet `PAR1` multi-row-group files, Thrift Compact codec, `PLAIN`, `RLE_DICTIONARY`/`PLAIN_DICTIONARY`, `DATA_PAGE` v1 & v2, optional null definition levels, column projection, and `pyarrow.parquet` differential harness.
- **Explicitly out of scope in v0.1.0**: Snappy/ZSTD/GZIP page compression codecs (raises `UnsupportedFeature` cleanly), nested repeated/list/struct columns (`max_rep_level > 0`), and DELTA_BINARY_PACKED encoding.
