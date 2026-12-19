# DuckDB C API V2 extension using Arrow UDFs

This example targets **DuckDB 2.0.1**. The V2 extension ABI is unstable:
the DuckDB executable, extension metadata, entrypoint and duckdb-neo bindings
must match the same DuckDB release. For the stable V1 API, keep using the
`duckdb` feature and `duckdb = "TypeName"` attribute.

Enable `arrow-udf/duckdb-v2` and `duckdb-neo/build-extension` as in
[Cargo.toml](Cargo.toml). The `duckdb_v2` attribute names a registration
function; the SQL name comes from the UDF signature. Call the generated
function from the V2 extension entrypoint:

```rust
use arrow_udf::function;
use duckdb_neo::{duckdb_entrypoint_c_api_v2, extension::Extension};

#[function("double_it(int32) -> int64", duckdb_v2 = "register_double")]
fn double_it(x: i32) -> i64 {
    i64::from(x) * 2
}

#[duckdb_entrypoint_c_api_v2(extension_name = "my_extension", api_version = "v2.0.1")]
pub fn init(ext: &Extension) -> Result<(), Box<dyn std::error::Error>> {
    register_double(ext)?;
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
