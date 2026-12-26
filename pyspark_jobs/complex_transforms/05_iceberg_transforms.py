import sys
from pathlib import Path

job_root = Path(__file__).resolve().parent.parent

if str(job_root) not in sys.path:
    sys.path.insert(0, str(job_root))

from complex_transforms.marts.inventory_health import (  # noqa: E402
    run_inventory_health_transforms,
)
from complex_transforms.marts.sales_summary import (  # noqa: E402
    run_sales_transforms,
)
from utils.pyspark_env_config import load_project_env, resolve_spark_env  # noqa: E402
from utils.spark_session import get_spark_session  # noqa: E402


def main() -> None:
    load_project_env()
    spark = get_spark_session(
        env=resolve_spark_env(),
        app_name="Iceberg-Batch-Transform",
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        run_sales_transforms(spark)
        run_inventory_health_transforms(spark)
        print("Lakehouse Batch Transforms Complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
