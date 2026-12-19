# Copyright 2024 RisingWave Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from decimal import Decimal
import threading
from arrow_udf import udf, UdfServer, DecimalType, JsonType
import pyarrow as pa
import pyarrow.flight as flight
import datetime
from typing import Any


def flight_server():
    server = UdfServer(location="localhost:8815")
    server.add_function(add)
    server.add_function(return_all)
    return server


def flight_client():
    client = flight.FlightClient(("localhost", 8815))
    return client


# Define a scalar function
@udf(input_types=["INT", "INT"], result_type="INT")
def add(x, y):
    return x + y


@udf(
    input_types=[
        "null",
        "boolean",
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float32",
        "float64",
        "decimal",
        "date32",
        "time64",
        "timestamp",
        "interval",
        "string",
        "large_string",
        "binary",
        "large_binary",
        "json",
        "int[]",
        "struct<a:int, b:string>",
    ],
    result_type="""struct<
        null: null,
        boolean: boolean,
        int8: int8,
        int16: int16,
        int32: int32,
        int64: int64,
        uint8: uint8,
        uint16: uint16,
        uint32: uint32,
        uint64: uint64,
        float32: float32,
        float64: float64,
        decimal: decimal,
        date32: date32,
        time64: time64,
        timestamp: timestamp,
        interval: interval,
        string: string,
        large_string: large_string,
        binary: binary,
        large_binary: large_binary,
        json: json,
        list: int[],
        struct: struct<a:int, b:string>,
    >""",
)
def return_all(
    null,
    bool,
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    u64,
    f32,
    f64,
    decimal,
    date,
    time,
    timestamp,
    interval,
    string,
    large_string,
    binary,
    large_binary,
    json,
    list,
    struct,
):
    return {
        "null": null,
        "boolean": bool,
        "int8": i8,
        "int16": i16,
        "int32": i32,
        "int64": i64,
        "uint8": u8,
        "uint16": u16,
        "uint32": u32,
        "uint64": u64,
        "float32": f32,
        "float64": f64,
        "decimal": decimal,
        "date32": date,
        "time64": time,
        "timestamp": timestamp,
        "interval": interval,
        "string": string,
        "large_string": large_string,
        "binary": binary,
        "large_binary": large_binary,
        "json": json,
        "list": list,
        "struct": struct,
    }


def test_extension_scalar_as_py_signature():
    json_array = pa.ExtensionArray.from_storage(
        JsonType(), pa.array(['{"a": 1}', '{"b": 2}'], type=pa.string())
    )
    decimal_array = pa.ExtensionArray.from_storage(
        DecimalType(), pa.array(["1.5"], type=pa.string())
    )

    # Calling with the keyword directly guards the signature on every pyarrow version;
    # only 20 through 24 forward it on their own.
    assert json_array[0].as_py(maps_as_pydicts="strict") == {"a": 1}
    assert decimal_array[0].as_py(maps_as_pydicts="strict") == Decimal("1.5")

    # The path that raised in practice: pyarrow unwrapping the scalars of a nested array.
    nested = pa.ListArray.from_arrays(pa.array([0, 2], type=pa.int32()), json_array)
    assert nested.to_pylist() == [[{"a": 1}, {"b": 2}]]


def test_simple():
    LEN = 64
    data = pa.Table.from_arrays(
        [pa.array(range(0, LEN)), pa.array(range(0, LEN))], names=["x", "y"]
    )

    batches = data.to_batches(max_chunksize=512)

    with flight_client() as client, flight_server() as server:
        flight_info = flight.FlightDescriptor.for_path(b"add")
        writer, reader = client.do_exchange(descriptor=flight_info)
        with writer:
            writer.begin(schema=data.schema)
            for batch in batches:
                writer.write_batch(batch)
            writer.done_writing()

            chunk = reader.read_chunk()
            assert len(chunk.data) == LEN
            assert chunk.data.column("add").equals(
                pa.array(range(0, LEN * 2, 2), type=pa.int32())
            )


def test_io_concurrency():
    serial_threads = set()
    second_row_started = threading.Event()

    @udf(input_types=["INT"], result_type="INT")
    def serial(x):
        serial_threads.add(threading.get_ident())
        return x

    @udf(input_types=["INT"], result_type="INT", io_threads=2)
    def concurrent(x):
        # Row 0 can only finish if another worker starts row 1. The timeout
        # bounds a deadlock if execution regresses to a single worker.
        if x == 0 and not second_row_started.wait(timeout=10):
            raise TimeoutError("row 1 did not start while row 0 was waiting")
        if x == 1:
            second_row_started.set()
        return x

    values = pa.array(range(64), type=pa.int32())
    batch = pa.record_batch([values], names=["x"])
    with flight_client() as client, flight_server() as server:
        server.add_function(serial)
        server.add_function(concurrent)
        for name in ("serial", "concurrent"):
            descriptor = flight.FlightDescriptor.for_path(name.encode())
            writer, reader = client.do_exchange(descriptor=descriptor)
            with writer:
                writer.begin(batch.schema)
                writer.write_batch(batch)
                writer.done_writing()
                result = reader.read_all()

            # Both modes must preserve every row in input order.
            assert result.column(name).combine_chunks().equals(values)

    assert len(serial_threads) == 1


def test_all_types():
    arrays = [
        pa.array([None, None], type=pa.null()),
        pa.array([None, True], type=pa.bool_()),
        pa.array([None, 1], type=pa.int8()),
        pa.array([None, 2], type=pa.int16()),
        pa.array([None, 3], type=pa.int32()),
        pa.array([None, 4], type=pa.int64()),
        pa.array([None, 5], type=pa.uint8()),
        pa.array([None, 6], type=pa.uint16()),
        pa.array([None, 7], type=pa.uint32()),
        pa.array([None, 8], type=pa.uint64()),
        pa.array([None, 9], type=pa.float32()),
        pa.array([None, 10], type=pa.float64()),
        pa.ExtensionArray.from_storage(
            DecimalType(),
            pa.array([None, "12345678901234567890.1234567890"], type=pa.string()),
        ),
        pa.array([None, datetime.date(2023, 6, 1)], type=pa.date32()),
        pa.array([None, datetime.time(1, 2, 3, 456789)], type=pa.time64("us")),
        pa.array(
            [None, datetime.datetime(2023, 6, 1, 1, 2, 3, 456789)],
            type=pa.timestamp("us"),
        ),
        pa.array([None, (1, 2, 3)], type=pa.month_day_nano_interval()),
        pa.array([None, "string"], type=pa.string()),
        pa.array([None, "large_string"], type=pa.large_string()),
        pa.array([None, "binary"], type=pa.binary()),
        pa.array([None, "large_binary"], type=pa.large_binary()),
        pa.ExtensionArray.from_storage(
            JsonType(), pa.array([None, '{ "key": 1 }'], type=pa.string())
        ),
        pa.array([None, [1]], type=pa.list_(pa.int32())),
        pa.array(
            [None, {"a": 1, "b": "string"}],
            type=pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.string())]),
        ),
    ]
    batch = pa.RecordBatch.from_arrays(arrays, names=["" for _ in arrays])

    with flight_client() as client, flight_server() as server:
        flight_info = flight.FlightDescriptor.for_path(b"return_all")
        writer, reader = client.do_exchange(descriptor=flight_info)
        with writer:
            writer.begin(schema=batch.schema)
            writer.write_batch(batch)
            writer.done_writing()

            chunk = reader.read_chunk()
            column = chunk.data.column(0)
            assert all(v.as_py() is None for _, v in column[0].items())
            assert [v.as_py() for _, v in column[1].items()] == [
                None,
                True,
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9.0,
                10.0,
                Decimal("12345678901234567890.1234567890"),
                datetime.date(2023, 6, 1),
                datetime.time(1, 2, 3, 456789),
                datetime.datetime(2023, 6, 1, 1, 2, 3, 456789),
                (1, 2, 3),
                "string",
                "large_string",
                b"binary",
                b"large_binary",
                {"key": 1},
                [1],
                {"a": 1, "b": "string"},
            ]
