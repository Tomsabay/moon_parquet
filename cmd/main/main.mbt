///|
fn run_demo() -> Unit raise @pq.ParquetError {
  let tbl = @pq.ParquetTable::new(
    [
      ("id", @pq.ParquetColumn::Int64Col([Some(1L), Some(2L), None, Some(4L)])),
      (
        "region",
        @pq.ParquetColumn::Utf8Col([
          Some("EU"),
          Some("APAC"),
          Some("深圳"),
          None,
        ]),
      ),
      (
        "score",
        @pq.ParquetColumn::DoubleCol([
          Some(98.5),
          None,
          Some(-12.25),
          Some(42.0),
        ]),
      ),
      (
        "active",
        @pq.ParquetColumn::BoolCol([Some(true), Some(false), None, Some(true)]),
      ),
    ],
    metadata=[("producer", "moon_parquet")],
  )
  let raw = @pq.write_parquet(tbl, row_group_size=2)
  let reloaded = @pq.read_parquet(raw)
  let projected = @pq.read_parquet(raw, columns=Some(["region", "score"]))
  println(
    "PARQUET DEMO: \{raw.length()}B | row_groups=\{reloaded.num_row_groups} | rows=\{reloaded.num_rows()} | exact_roundtrip=\{tbl.equals_data(reloaded)} | projected_cols=\{projected.num_columns()}",
  )
}

///|
fn main {
  let args = @env.args()
  let cmd = if args.length() >= 2 { args[1] } else { "demo" }
  try {
    match cmd {
      "demo" => run_demo()
      "roundtrip" => {
        if args.length() < 4 {
          println("Usage: moon_parquet roundtrip <in.parquet> <out.parquet>")
          return
        }
        let raw = @fs.read_file_to_bytes(args[2]) catch {
          e => {
            println("FS read error: \{@debug.to_string(e)}")
            return
          }
        }
        let tbl = @pq.read_parquet(raw)
        let out = @pq.write_parquet(tbl, row_group_size=1024)
        @fs.write_bytes_to_file(args[3], out) catch {
          e => {
            println("FS write error: \{@debug.to_string(e)}")
            return
          }
        }
        println(
          "OK roundtrip: rows=\{tbl.num_rows()} cols=\{tbl.num_columns()} rgs=\{tbl.num_row_groups} \{raw.length()}B -> \{out.length()}B",
        )
      }
      "project" => {
        if args.length() < 5 {
          println(
            "Usage: moon_parquet project <in.parquet> <out.parquet> <col1> [col2 ...]",
          )
          return
        }
        let raw = @fs.read_file_to_bytes(args[2]) catch {
          e => {
            println("FS read error: \{@debug.to_string(e)}")
            return
          }
        }
        let cols : Array[String] = []
        for i = 4; i < args.length(); i = i + 1 {
          cols.push(args[i])
        }
        let tbl = @pq.read_parquet(raw, columns=Some(cols))
        let out = @pq.write_parquet(tbl)
        @fs.write_bytes_to_file(args[3], out) catch {
          e => {
            println("FS write error: \{@debug.to_string(e)}")
            return
          }
        }
        println(
          "OK project: rows=\{tbl.num_rows()} projected_cols=\{tbl.num_columns()} \{raw.length()}B -> \{out.length()}B",
        )
      }
      _ =>
        println(
          "Unknown command: \{cmd}. Supported: demo | roundtrip | project",
        )
    }
  } catch {
    e => println("ParquetError: \{e}")
  }
}
