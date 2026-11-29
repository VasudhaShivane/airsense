"""Runs Bronze + Silver + Gold inside ONE Spark session (one JVM = far less RAM
on a laptop). In production you would deploy the three jobs separately."""
from __future__ import annotations

import time

from airsense.config import get_settings
from airsense.spark import bronze_job, gold_job, silver_job
from airsense.spark.session import get_spark


def main() -> None:
    s = get_settings()
    spark = get_spark("airsense-all")
    bronze_job.start(spark, s)
    time.sleep(20)  # give Bronze a head start so its first commit exists
    silver_job.start(spark, s)
    gold_job.start(spark, s)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
