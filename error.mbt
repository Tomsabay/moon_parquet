///|
/// Structured errors raised by `moon_parquet` operations.
#derive(Debug, Eq)
pub(all) suberror ParquetError {
  InvalidFile(String)
  ThriftError(String)
  UnsupportedFeature(String)
  SchemaError(String)
  ColumnNotFound(String)
  EncodingError(String)
}

///|
pub impl Show for ParquetError with fn output(self, logger) {
  let msg = match self {
    InvalidFile(m) => "InvalidFile(\{m})"
    ThriftError(m) => "ThriftError(\{m})"
    UnsupportedFeature(m) => "UnsupportedFeature(\{m})"
    SchemaError(m) => "SchemaError(\{m})"
    ColumnNotFound(m) => "ColumnNotFound(\{m})"
    EncodingError(m) => "EncodingError(\{m})"
  }
  logger.write_string(msg)
}
