# DuckDB C API V2 extension using Arrow UDFs

This example targets **DuckDB 2.0.1**. The V2 extension ABI is unstable:
the DuckDB executable, extension metadata, entrypoint and duckdb-neo bindings
must match the same DuckDB release.

Both APIs use the same `duckdb = "TypeName"` attribute. The feature selects
which registration code is generated for that type:

- V1: enable `arrow-udf/duckdb` and use `con.register_scalar_function::<DoubleIt>("double_it")?` (or `register_table_function` for a table function).
- V2: enable `arrow-udf/duckdb-v2` and `duckdb-neo/build-extension` as in
  [Cargo.toml](Cargo.toml). Call `DoubleIt::register(ext)?` in the extension
  entrypoint. The SQL name comes from the UDF signature.

```rust
use arrow_udf::function;
use duckdb_neo::{duckdb_entrypoint_c_api_v2, extension::Extension};

#[function("double_it(int32) -> int64", duckdb = "DoubleIt")]
fn double_it(x: i32) -> i64 {
    i64::from(x) * 2
}

#[duckdb_entrypoint_c_api_v2(extension_name = "my_extension", api_version = "v2.0.1")]
pub fn init(ext: &Extension) -> Result<(), Box<dyn std::error::Error>> {
    DoubleIt::register(ext)?;
    Ok(())
}
```

The adapter supports booleans, integers up to 64 bits, floats, strings,
binary, dates, microsecond times and timestamps, and lists of these types.
Table functions take constant arguments and expose one column named `value`.
A Rust UDF returning `Err` fails the SQL query with its error message.

Build and test from this directory:

```sh
make configure
make release
make test_release
duckdb -unsigned
```

```sql
LOAD './build/release/arrow_udf_duckdb_example.duckdb_extension';
SELECT hello('🦀'), split_words('one two'), sum_lists([1, 2], [3]);
SELECT sum(value) FROM generate_numbers(10000);
```
