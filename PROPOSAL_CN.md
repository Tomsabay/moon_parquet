# `moon_parquet` 项目申报书（MoonBit 2026 12 月黑客松 · 新项目方向）

- **项目名称**：`moon_parquet`（纯 MoonBit Apache Parquet 列式文件读写引擎与 Thrift Compact 编解码器）
- **开源仓库**：`https://github.com/Tomsabay/moon_parquet`（Apache-2.0）
- **项目性质**：原创纯 MoonBit 实现，对齐 Apache Parquet File Format 规范（<https://parquet.apache.org/docs/file-format/>，Apache-2.0）
- **所属方向**：数据处理与数据库（与 `moon_arrow` 互补：Arrow 管内存与 IPC，Parquet 管列式磁盘归档）

---

## 一、项目价值与生态定位

1. **生态缺口**：Apache Parquet 是数据湖、DuckDB、Spark、PyArrow 与 HuggingFace Datasets 的默认落盘格式；目前 `mooncakes.io` 与 GitHub 上均无纯 MoonBit Parquet 实现。
2. **生态位意义**：以零外部依赖的纯 MoonBit 实现 Thrift Compact 协议 + RLE/Bit-Packed Hybrid + 字典页 + DataPage v1/v2 + 列裁剪，让 MoonBit WASM/Native 程序能够直接读写标准 `.parquet` 文件。
3. **典型使用场景**：
   - 浏览器/边缘端 WASM 直接读取 HuggingFace / DuckDB / PyArrow 生成的 `.parquet` 数据集并仅解码所需列（列裁剪）；
   - MoonBit 数据流水线将结构化统计结果落盘为标准 `PAR1` 多 RowGroup 文件供 Python/DuckDB 直接分析；
   - 作为 MoonBit 生态内独立的零依赖 Thrift Compact 协议与 RLE 位压缩参考实现。

---

## 二、交付范围与工程边界

**v0.1.0 交付**：
- 零依赖 Thrift Compact Protocol 读写器（含前向兼容 `skip_value` 未知字段跳过）；
- `BOOLEAN`/`INT32`/`INT64`/`FLOAT`/`DOUBLE`/`BYTE_ARRAY`/`UTF8` 七类列式读写；
- `PLAIN`、`RLE` 定义层级、`DICTIONARY_PAGE` + `RLE_DICTIONARY`、DataPage v1 & v2、多 RowGroup 与列裁剪（跳过未选列块）；
- 三系统 × 四后端零警告 CI + `scripts/diff_test_pyarrow_parquet.py` 与官方 `pyarrow.parquet` 四组双向差分测试。

**v0.1.0 明确不做**：Snappy/ZSTD/GZIP 页压缩（明确报 `UnsupportedFeature`）、嵌套重复列（`max_rep_level > 0`）与 `DELTA_BINARY_PACKED`。

---

## 三、实现路径与技术理解

1. **为什么必须实现 `DICTIONARY_PAGE` + `RLE_DICTIONARY`**：PyArrow / DuckDB / Polars 写 Parquet 时默认对字符串和重复值开启字典编码。如果只实现 `PLAIN`，将无法读取绝大多数现实 `.parquet` 文件。本项目完整实现了任意位宽（0..32 bit）RLE/Bit-Packed Hybrid 解码器与字典页映射，确保开箱直读默认 PyArrow 产物。
2. **Thrift 前向兼容跳读**：不同版本的 `parquet-cpp` / `parquet-rs` 会在 `FileMetaData` 与 `ColumnMetaData` 中附带可选统计、BloomFilter 和逻辑类型字段；`CompactReader::skip_value` 递归跳过未知字段 ID，确保跨版本稳健解析。
