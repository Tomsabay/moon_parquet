name = "tomsabay/moon_parquet"

version = "0.1.0"

readme = "README.mbt.md"

repository = "https://github.com/Tomsabay/moon_parquet"

license = "Apache-2.0"

keywords = [
  "parquet",
  "apache-parquet",
  "thrift",
  "columnar",
  "storage",
  "rle",
  "analytics",
  "wasm",
]

preferred_target = "wasm"

description = "Pure-MoonBit Apache Parquet (PAR1) binary reader & writer with zero-dependency Thrift Compact Protocol, PLAIN/RLE-Hybrid/Dictionary decoding, column projection, and PyArrow interop."

import {
  "moonbitlang/x@0.5.10",
}
