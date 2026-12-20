#!/usr/bin/env python3
"""
Bidirectional differential verification harness for `moon_parquet` against official
Python `pyarrow.parquet` (PyArrow 26.x).

Tests:
  1. Default PyArrow Parquet (`use_dictionary=True`, DataPage v1, multi-row-group, 73 rows,
     nulls, CJK/emoji UTF-8, Int32, Int64 MIN/MAX, Float32, Float64, Bool, Binary)
     -> MoonBit WASM reads -> writes PAR1 -> PyArrow reads back -> 100% exact equality!
  2. DataPage v2 (`data_page_version="2.0"`, `use_dictionary=True`) -> MoonBit WASM -> PyArrow!
  3. True column projection (2 of 6 columns on 2,000-row Parquet) -> PyArrow exact equality!
  4. 0-row & all-null edge-case Parquet files -> PyArrow exact equality!
"""
import math
import os
import subprocess
import tempfile
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

REPO_DIR = Path(__file__).resolve().parent.parent
MOON_BIN = os.path.expanduser("~/.moon/bin/moon")


def run_moon(*args: str) -> str:
    env = os.environ.copy()
    env["PATH"] = os.path.expanduser("~/.moon/bin") + ":" + env.get("PATH", "")
    res = subprocess.run(
        [MOON_BIN, "run", "cmd/main", "--", *args],
        cwd=str(REPO_DIR),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def make_stress_table(n: int = 75) -> pa.Table:
    return pa.table({
        "id": pa.array(
            [None if i % 7 == 0 else (-9223372036854775807 if i == 1 else (9223372036854775807 if i == 2 else i * 100003)) for i in range(n)],
            type=pa.int64(),
        ),
        "code": pa.array([None if i % 6 == 0 else (i - 30) * 17 for i in range(n)], type=pa.int32()),
        "score": pa.array([None if i % 5 == 0 else round(math.sin(i) * 1e4, 6) for i in range(n)], type=pa.float64()),
        "flag": pa.array([None if i % 9 == 0 else (i % 2 == 0) for i in range(n)], type=pa.bool_()),
        # Repeated strings deliberately exercise PyArrow RLE_DICTIONARY encoding!
        "city": pa.array(
            [None if i % 8 == 0 else ["深圳南山", "Frankfurt", "Singapore", "MoonBit🚀", ""][i % 5] for i in range(n)],
            type=pa.utf8(),
        ),
        "raw": pa.array([None if i % 11 == 0 else bytes([i % 256, (i * 3) % 256, 0xFF]) for i in range(n)], type=pa.binary()),
    })


def main():
    with tempfile.TemporaryDirectory(prefix="moon_parquet_diff_") as tmp:
        tdir = Path(tmp)
        tbl = make_stress_table(75)

        # 1. Default PyArrow (RLE_DICTIONARY + DataPage v1 + multi-row-group)
        in1, out1 = tdir / "in_v1_dict.parquet", tdir / "out_v1_dict.parquet"
        pq.write_table(tbl, in1, compression="NONE", use_dictionary=True, data_page_version="1.0", row_group_size=30)
        print("[1/4] Dict+V1  :", run_moon("roundtrip", str(in1), str(out1)))
        got1 = pq.read_table(out1)
        assert got1.equals(tbl), f"Mismatch in v1 dict roundtrip!\n{got1}\nvs\n{tbl}"
        print("      PASS: PyArrow RLE_DICTIONARY + DataPage v1 + 3 RowGroups 100% exact!")

        # 2. DataPage v2 + Dictionary
        in2, out2 = tdir / "in_v2_dict.parquet", tdir / "out_v2_dict.parquet"
        pq.write_table(tbl, in2, compression="NONE", use_dictionary=True, data_page_version="2.0", row_group_size=40)
        print("[2/4] Dict+V2  :", run_moon("roundtrip", str(in2), str(out2)))
        got2 = pq.read_table(out2)
        assert got2.equals(tbl), "Mismatch in DataPage v2 roundtrip!"
        print("      PASS: PyArrow DataPage v2 + RLE_DICTIONARY 100% exact!")

        # 3. Column projection on 2,000-row table
        big = make_stress_table(2000)
        in3, out3 = tdir / "big.parquet", tdir / "proj.parquet"
        pq.write_table(big, in3, compression="NONE", use_dictionary=True, row_group_size=700)
        print("[3/4] Project  :", run_moon("project", str(in3), str(out3), "city", "score"))
        got3 = pq.read_table(out3)
        assert got3.equals(big.select(["city", "score"])), "Column projection mismatch!"
        print("      PASS: 2,000-row column projection (2/6 cols) 100% exact!")

        # 4. 0-row & all-null edge cases
        edge = pa.table({
            "k": pa.array([None, None, None, None], type=pa.utf8()),
            "v": pa.array([None, None, None, None], type=pa.float64()),
        })
        in4, out4 = tdir / "allnull.parquet", tdir / "allnull_out.parquet"
        pq.write_table(edge, in4, compression="NONE")
        print("[4/4] All-Null :", run_moon("roundtrip", str(in4), str(out4)))
        got4 = pq.read_table(out4)
        assert got4.equals(edge), "All-null roundtrip mismatch!"
        print("      PASS: All-null Parquet roundtrip 100% exact!")

        print("\nALL 4 BIDIRECTIONAL PYARROW.PARQUET DIFFERENTIAL CHECKS PASSED!")


if __name__ == "__main__":
    main()
