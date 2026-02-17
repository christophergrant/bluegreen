"""
Integration test conftest — uses real PySpark (no mocking).

The parent tests/conftest.py mocks pyspark for unit tests.
We undo those mocks here so real PySpark imports work.
"""

from __future__ import annotations

import os
import sys

import pytest

# Remove any MagicMock entries the parent conftest injected
for mod_name in list(sys.modules):
    if mod_name == "pyspark" or mod_name.startswith("pyspark."):
        mod = sys.modules[mod_name]
        if mod is None or (hasattr(mod, "_mock_name") or type(mod).__name__ == "MagicMock"):
            del sys.modules[mod_name]


def pytest_addoption(parser):
    """Custom CLI options for integration tests."""
    parser.addoption(
        "--checkpoint-dir",
        type=str,
        default=None,
        help="Path to pre-built V1 checkpoints for cross-version tests",
    )


# ── Shared fileops test fixtures ────────────────────────────────────────────


def populate_test_dir(base_path: str, num_files: int, file_size_bytes: int) -> list[str]:
    """Create *num_files* files of *file_size_bytes* random bytes under *base_path*.

    Uses plain Python (works locally and on executors).  Returns the list of
    created file paths.
    """
    os.makedirs(base_path, exist_ok=True)
    paths = []
    for i in range(num_files):
        subdir = os.path.join(base_path, f"batch_{i // 50}")
        os.makedirs(subdir, exist_ok=True)
        fpath = os.path.join(subdir, f"file_{i:05d}.bin")
        with open(fpath, "wb") as f:
            f.write(os.urandom(file_size_bytes))
        paths.append(fpath)
    return paths


def populate_test_dir_spark(spark, base_path: str, num_files: int, file_size_bytes: int):
    """Generate test files using Spark — writes via mapInArrow so it works
    both locally and on remote executors (FUSE mount).

    Useful for populating Volumes in remote integration tests.
    """
    import pyarrow as pa
    from pyspark.sql import functions as fn
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    result_schema = StructType(
        [
            StructField("path", StringType()),
            StructField("size", IntegerType()),
        ]
    )

    df = spark.range(num_files).withColumn(
        "dst",
        fn.concat(
            fn.lit(base_path + "/batch_"),
            (fn.col("id") / fn.lit(50)).cast("int"),
            fn.lit("/file_"),
            fn.lpad(fn.col("id").cast("string"), 5, "0"),
            fn.lit(".bin"),
        ),
    )

    def _write_batch(iterator):
        for batch in iterator:
            dst_col = batch.column("dst")
            path_list = []
            size_list = []
            for idx in range(batch.num_rows):
                fpath = dst_col[idx].as_py()
                os.makedirs(os.path.dirname(fpath), exist_ok=True)
                data = os.urandom(file_size_bytes)
                with open(fpath, "wb") as f:
                    f.write(data)
                path_list.append(fpath)
                size_list.append(len(data))
            yield pa.RecordBatch.from_arrays(
                [pa.array(path_list, type=pa.string()), pa.array(size_list, type=pa.int32())],
                names=["path", "size"],
            )

    results = df.repartition(4).mapInArrow(_write_batch, schema=result_schema).collect()
    return results


@pytest.fixture
def make_test_dir(tmp_path):
    """Factory fixture: create a temp directory populated with test files.

    Usage::

        src = make_test_dir(num_files=100, file_size_bytes=128)
    """

    def _make(*, num_files: int = 100, file_size_bytes: int = 128, name: str = "src"):
        base = str(tmp_path / name)
        populate_test_dir(base, num_files, file_size_bytes)
        return base

    return _make
