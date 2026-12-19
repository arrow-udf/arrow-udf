use arrow_udf::function;
use duckdb_neo::{duckdb_entrypoint_c_api_v2, extension::Extension};
use std::error::Error;
use std::fmt::Write;

#[function("hello(varchar) -> varchar", duckdb = "Hello")]
fn hello(name: &str, writer: &mut impl Write) {
    write!(writer, "Hello {}!", name).unwrap();
}

#[function("split_words(varchar) -> varchar[]", duckdb = "SplitWords")]
fn split_words(input: &str) -> impl Iterator<Item = &str> {
    input.split_whitespace()
}

#[function("sum_lists(int32[], int32[]) -> int32", duckdb = "SumLists")]
fn sum_lists(left: &[i32], right: &[i32]) -> Result<i32, &'static str> {
    left.iter()
        .chain(right)
        .try_fold(0i32, |acc, &x| acc.checked_add(x))
        .ok_or("sum_lists overflow")
}

#[function("generate_numbers(int32) ->> int32", duckdb = "GenerateNumbers")]
fn generate_numbers(n: i32) -> impl Iterator<Item = i32> {
    0..n
}

#[duckdb_entrypoint_c_api_v2(extension_name = "arrow_udf_duckdb_example", api_version = "v2.0.1")]
pub fn extension_entrypoint(extension: &Extension) -> Result<(), Box<dyn Error>> {
    Hello::register(extension)?;
    SplitWords::register(extension)?;
    SumLists::register(extension)?;
    GenerateNumbers::register(extension)?;
    Ok(())
}
