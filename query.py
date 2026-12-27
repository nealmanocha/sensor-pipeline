"""Stage 4: query the data lake with SQL.

DuckDB reads the Parquet files straight out of S3, the same way Amazon Athena
does. The date/hour folder names become columns you can filter on.

Usage:
    python query.py                      # run the built-in report
    python query.py "SELECT COUNT(*) FROM readings"   # run your own SQL
"""

import sys

import duckdb

import config

REPORT = {
    "Overview": """
        SELECT COUNT(*) AS readings,
               COUNT(DISTINCT sensor_id) AS sensors,
               MIN(ts) AS first_reading,
               MAX(ts) AS last_reading
        FROM readings
    """,
    "Per sensor": """
        SELECT sensor_id,
               COUNT(*) AS readings,
               ROUND(AVG(temp_c), 2) AS avg_temp_c,
               ROUND(MIN(temp_c), 2) AS min_temp_c,
               ROUND(MAX(temp_c), 2) AS max_temp_c,
               COUNT(*) FILTER (WHERE is_anomaly) AS anomalies
        FROM readings
        GROUP BY sensor_id
        ORDER BY sensor_id
    """,
    "Latest anomalies": """
        SELECT ts, sensor_id, temp_c, rolling_avg_c,
               ROUND(temp_c - rolling_avg_c, 2) AS diff_c
        FROM readings
        WHERE is_anomaly
        ORDER BY ts DESC
        LIMIT 10
    """,
    "Readings per partition": """
        SELECT date, hour, COUNT(*) AS readings
        FROM readings
        GROUP BY date, hour
        ORDER BY date, hour
    """,
}


def connect():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")

    settings = [
        "TYPE s3",
        f"KEY_ID '{config.AWS_ACCESS_KEY_ID}'",
        f"SECRET '{config.AWS_SECRET_ACCESS_KEY}'",
        f"REGION '{config.AWS_REGION}'",
    ]
    if config.S3_ENDPOINT:
        host = config.S3_ENDPOINT.split("://", 1)[-1]
        use_ssl = "true" if config.S3_ENDPOINT.startswith("https") else "false"
        settings += [f"ENDPOINT '{host}'", "URL_STYLE 'path'", f"USE_SSL {use_ssl}"]
    con.execute(f"CREATE SECRET lake ({', '.join(settings)})")

    path = f"s3://{config.S3_BUCKET}/{config.S3_PREFIX}/*/*/*.parquet"
    con.execute(f"CREATE VIEW readings AS SELECT * FROM read_parquet('{path}', hive_partitioning = true)")
    return con


def main():
    con = connect()
    if len(sys.argv) > 1:
        con.sql(" ".join(sys.argv[1:])).show()
        return
    for title, sql in REPORT.items():
        print(f"\n== {title} ==")
        con.sql(sql).show()


if __name__ == "__main__":
    main()
