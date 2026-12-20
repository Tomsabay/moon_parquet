# moon_parquet

**纯 MoonBit 实现的 Apache Parquet (`PAR1`) 列式文件读写引擎（零依赖 Thrift Compact 协议、PLAIN / RLE-BitPacked Hybrid / 字典页编解码与列裁剪）。**

核心包零第三方依赖，通吃 `wasm` / `wasm-gc` / `js` / `native` 四后端零警告测试，已通过与 Python 官方 **`pyarrow.parquet` (PyArrow 26.0.1)** 的双向字节级差分验证（覆盖默认 `RLE_DICTIONARY`、DataPage v1/v2、多 RowGroup、2,000 行列裁剪与全空边界）。

```bash
moon check --deny-warn
moon test --target all
moon run cmd/main -- demo
python3 scripts/diff_test_pyarrow_parquet.py
```

开源协议：Apache-2.0（全部代码为原生纯 MoonBit 原创实现）。
