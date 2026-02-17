"""
Pre-mock pyspark modules so bluegreen can be imported without them installed.

pyspark.dbutils is set to None so ``from pyspark.dbutils import DBUtils``
raises ImportError, ensuring StreamOperator._resolve_dbutils returns None
and filesystem methods use local pathlib/shutil in tests.
"""

import sys
from unittest.mock import MagicMock

for mod in [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.streaming",
    "opentelemetry",
    "opentelemetry.trace",
    "opentelemetry.context",
]:
    if mod not in sys.modules:
        sys.modules[mod] = MagicMock()

sys.modules["pyspark.dbutils"] = None  # type: ignore[assignment]  # intentionally block DBUtils import
