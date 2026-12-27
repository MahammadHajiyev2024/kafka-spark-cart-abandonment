"""Maintenance job: merge small Delta files and delete old ones. Run by hand, not a stream.

Every micro-batch adds a few small files, so the tables slowly collect thousands of them. Running
this next to the streaming jobs is safe: compaction cannot conflict with appends, and streams
reading the tables ignore it because no rows change. It is much faster while they are stopped.
"""

import config
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from streaming import build_spark

APPEND_ONLY_TABLES = [
    config.BRONZE_EVENTS_PATH,
    config.BRONZE_DLQ_PATH,
    config.SILVER_SESSIONS_PATH,
]
# Not compacted: it stays small, and compaction can conflict with the Gold job's merges.
MERGED_TABLES = [config.GOLD_FUNNEL_PATH]


def report(table: DeltaTable, path: str, step: str) -> None:
    row = table.detail().select("numFiles", "sizeInBytes").first()
    print(
        f"[optimize] {path} {step}: {row.numFiles} files, {row.sizeInBytes // 1024} KB", flush=True
    )


def maintain(spark: SparkSession, path: str, compact: bool) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        print(f"[optimize] {path} does not exist yet, skipping", flush=True)
        return
    table = DeltaTable.forPath(spark, path)
    report(table, path, "before")
    if compact:
        table.optimize().executeCompaction()
    # Keeps Delta's default of 7 days. A stream that is behind still needs the original small
    # files, so deleting them sooner could break it.
    table.vacuum()
    report(table, path, "after")


def main() -> None:
    spark = build_spark("optimize_tables")
    # VACUUM lists each table's folder in 10,000 tasks by default, which takes over a minute here.
    spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "4")
    for path in APPEND_ONLY_TABLES:
        maintain(spark, path, compact=True)
    for path in MERGED_TABLES:
        maintain(spark, path, compact=False)
    spark.stop()


if __name__ == "__main__":
    main()
