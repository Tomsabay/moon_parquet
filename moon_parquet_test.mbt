///|
test "RLE/Bit-Packed hybrid definition level & PLAIN bool encoding across byte boundaries" {
  let sizes = [0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65]
  for n in sizes {
    let vals : Array[Bool] = Array(capacity=n)
    for i = 0; i < n; i = i + 1 {
      vals.push(i % 3 != 0)
    }
    let encoded = @moon_parquet.encode_def_levels_v1(vals)
    let body_len = @moon_parquet.read_i32_le(encoded, 0)
    let decoded = @moon_parquet.decode_rle_hybrid(
      encoded,
      4,
      4 + body_len,
      1,
      n,
    )
    assert_eq(decoded.length(), n)
    for i = 0; i < n; i = i + 1 {
      assert_eq(decoded[i] == 1, vals[i])
    }

    let b_enc = @moon_parquet.encode_plain_bools(vals)
    let (b_dec, _) = @moon_parquet.decode_plain_bools(b_enc, 0, n)
    assert_eq(b_dec, vals)
  }
}

///|
test "Parquet multi-row-group write & read across all 7 types with nulls & UTF-8" {
  let tbl = @moon_parquet.ParquetTable::new(
    [
      (
        "id",
        @moon_parquet.ParquetColumn::Int64Col([
          Some(10L),
          None,
          Some(-9223372036854775807L),
          Some(9223372036854775807L),
          Some(0L),
        ]),
      ),
      (
        "code",
        @moon_parquet.ParquetColumn::Int32Col([
          Some(1),
          Some(-42),
          None,
          Some(2147483647),
          Some(0),
        ]),
      ),
      (
        "f32",
        @moon_parquet.ParquetColumn::FloatCol([
          Some(1.5),
          None,
          Some(-2.25),
          Some(0.0),
          Some(8.0),
        ]),
      ),
      (
        "score",
        @moon_parquet.ParquetColumn::DoubleCol([
          Some(3.1415926535),
          Some(-1.0e9),
          None,
          Some(0.0),
          Some(1.0e-9),
        ]),
      ),
      (
        "flag",
        @moon_parquet.ParquetColumn::BoolCol([
          Some(true),
          Some(false),
          None,
          Some(true),
          Some(false),
        ]),
      ),
      (
        "name",
        @moon_parquet.ParquetColumn::Utf8Col([
          Some("alpha"),
          Some("深圳南山"),
          None,
          Some(""),
          Some("Parquet🚀"),
        ]),
      ),
      (
        "raw",
        @moon_parquet.ParquetColumn::BinaryCol([
          Some(b"\x01\x02\xFF"),
          None,
          Some(b""),
          Some(b"\xDE\xAD"),
          Some(b"\x00"),
        ]),
      ),
    ],
    metadata=[("env", "test"), ("spec", "parquet-2.6")],
  )
  // Force 3 row groups (2 + 2 + 1 rows)
  let bytes = @moon_parquet.write_parquet(tbl, row_group_size=2)
  let got = @moon_parquet.read_parquet(bytes)
  assert_eq(got.num_row_groups, 3)
  assert_eq(got.num_rows(), 5)
  assert_true(tbl.equals_data(got))
  assert_eq(got.key_value_metadata, [("env", "test"), ("spec", "parquet-2.6")])

  // Column projection reads only requested columns
  let proj = @moon_parquet.read_parquet(bytes, columns=Some(["name", "id"]))
  assert_eq(proj.num_columns(), 2)
  assert_eq(proj.fields()[0].name, "name")
  assert_eq(proj.fields()[1].name, "id")
  assert_eq(proj.column("name"), tbl.column("name"))
  assert_eq(proj.column("id"), tbl.column("id"))
}

///|
test "empty 0-row table, all-null column & malformed PAR1 error handling" {
  let empty_tbl = @moon_parquet.ParquetTable::new([
    ("a", @moon_parquet.ParquetColumn::Int64Col([])),
    ("b", @moon_parquet.ParquetColumn::Utf8Col([])),
  ])
  let eb = @moon_parquet.write_parquet(empty_tbl)
  let eg = @moon_parquet.read_parquet(eb)
  assert_eq(eg.num_rows(), 0)
  assert_true(empty_tbl.equals_data(eg))

  let all_null = @moon_parquet.ParquetTable::new([
    ("x", @moon_parquet.ParquetColumn::DoubleCol([None, None, None, None])),
    ("y", @moon_parquet.ParquetColumn::Utf8Col([None, None, None, None])),
  ])
  let nb = @moon_parquet.write_parquet(all_null)
  let ng = @moon_parquet.read_parquet(nb)
  assert_true(all_null.equals_data(ng))
  assert_eq(ng.column("x").null_count(), 4)

  let bad_magic = try {
    let _ = @moon_parquet.read_parquet(b"NOTPAR1000000000")
    false
  } catch {
    @moon_parquet.ParquetError::InvalidFile(_) => true
    _ => false
  }
  assert_true(bad_magic)
}
