import os
import sys
import time
from pathlib import Path

import pytest

os.environ["TZ"] = "UTC"  # Spark session TZ is UTC; make Python's collect() conversion match
time.tzset()

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "framework" / "src"))
for skill in ("infa-inventory", "infa-parameter-files", "workflow-to-databricks-job", "medallion-layering"):
    sys.path.insert(0, str(ROOT / ".claude" / "skills" / skill / "scripts"))


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("infa2dbx-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()
