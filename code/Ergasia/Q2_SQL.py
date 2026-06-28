from __future__ import annotations

import argparse
import os
import sys

from time import perf_counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, DoubleType
from pyspark.sql.functions import to_timestamp, year, month, row_number
from pyspark.sql.window import Window

# Keep the Python executable the same on the driver and on Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Explicit types keep the example deterministic and easy to compare with the RDD and SQL versions.
# EMPLOYEES_SCHEMA = StructType(
#     [
#         StructField("id", IntegerType()),
#         StructField("name", StringType()),
#         StructField("salary", IntegerType()),
#         StructField("dep_id", IntegerType()),
#     ]
# )

CRIME_SCHEMA = StructType([
    StructField("DR_NO", StringType(), True),
    StructField("Date Rptd", StringType(), True),
    StructField("DATE OCC", StringType(), True),
    StructField("TIME OCC", IntegerType(), True),
    StructField("AREA", IntegerType(), True),
    StructField("AREA NAME", StringType(), True),
    StructField("Rpt Dist No", IntegerType(), True),
    StructField("Part 1-2", IntegerType(), True),
    StructField("Crm Cd", IntegerType(), True),
    StructField("Crm Cd Desc", StringType(), True),
    StructField("Mocodes", StringType(), True),
    StructField("Vict Age", IntegerType(), True),
    StructField("Vict Sex", StringType(), True),
    StructField("Vict Descent", StringType(), True),
    StructField("Premis Cd", IntegerType(), True),
    StructField("Premis Desc", StringType(), True),
    StructField("Weapon Used Cd", StringType(), True),
    StructField("Weapon Desc", StringType(), True),
    StructField("Status", StringType(), True),
    StructField("Status Desc", StringType(), True),
    StructField("Crm Cd 1", StringType(), True),
    StructField("Crm Cd 2", StringType(), True),
    StructField("Crm Cd 3", StringType(), True),
    StructField("Crm Cd 4", StringType(), True),
    StructField("LOCATION", StringType(), True),
    StructField("Cross Street", StringType(), True),
    StructField("LAT", DoubleType(), True),
    StructField("LON", DoubleType(), True),
])

def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def write_local_csv_output(output_path: str, rows: list[tuple[str, int]]) -> None:
    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, "part-00000")
    with open(output_file, "w", encoding="utf-8") as file_handle:
        for row in rows:
            file_handle.write(",".join(str(value) for value in row) + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute yearly income for all employees using the DataFrame API.",
    )
    parser.add_argument("--base-path", help="Base path that contains examples/ and the default output location.")
    parser.add_argument("--data1019", help="Explicit crime 1 CSV path.")
    parser.add_argument("--data2025", help="Explicit crime 2 CSV path.")
    parser.add_argument("--output", help="Explicit output path.")
    parser.add_argument("--master", help="Optional Spark master.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    crime_data_1019_path = args.data1019 or (
        build_path(args.base_path, "mydata/LA_Crime_Data_2010_2019.csv")
        if args.base_path
        else "mydata/LA_Crime_Data_2010_2019.csv"
    )

    crime_data_2025_path = args.data2025 or (
        build_path(args.base_path, "mydata/LA_Crime_Data_2020_2025.csv")
        if args.base_path
        else "mydata/LA_Crime_Data_2010_2019.csv"
    )

    # employees_path = args.employees or (
    #     build_path(args.base_path, "examples/employees.csv")
    #     if args.base_path
    #     else "examples/employees.csv"
    # )

    builder = SparkSession.builder.appName("DF query 2 execution")
    # The same script can be reused locally or through spark-submit on a cluster.
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in crime_data_1019_path:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(args.base_path, f"Exercise_Q2_SQL_{spark.sparkContext.applicationId}")

    crime_data_1019 = spark.read.csv(crime_data_1019_path, schema=CRIME_SCHEMA , header=True)
    crime_data_2025 = spark.read.csv(crime_data_2025_path, schema=CRIME_SCHEMA, header=True)

    crime_data_1019.createOrReplaceTempView("crime_data_1019")
    crime_data_2025.createOrReplaceTempView("crime_data_2025")
    # crime_data_1019_filtered = crime_data_1019.filter(col("Premis Desc") == "STREET").select("TIME OCC")
    # crime_data_2025_filtered = crime_data_2025.filter(col("Premis Desc") == "STREET").select("TIME OCC")

    # Combine two datasets
    unioned_crime_data = crime_data_1019.union(crime_data_2025)

    # Timekeeping start
    start = perf_counter()

    result_before_limit = spark.sql("""
        WITH unioned AS (
            SELECT * FROM crime_data_1019
            UNION ALL
            SELECT * FROM crime_data_2025
        ),
        parsed AS (
            SELECT
                YEAR(TO_TIMESTAMP(`DATE OCC`, 'yyyy MMM dd hh:mm:ss a')) AS year,
                MONTH(TO_TIMESTAMP(`DATE OCC`, 'yyyy MMM dd hh:mm:ss a')) AS month
            FROM unioned
            WHERE `DATE OCC` IS NOT NULL
        ),
        aggregated AS (
            SELECT
                year,
                month,
                COUNT(*) AS crime_total
            FROM parsed
            GROUP BY year, month
        ),
        ranked AS (
            SELECT
                year,
                month,
                crime_total,
                ROW_NUMBER() OVER (PARTITION BY year ORDER BY crime_total DESC) AS ranking
            FROM aggregated
        )
        SELECT year, month, crime_total, ranking
        FROM ranked
        WHERE ranking <= 3
        AND year IS NOT NULL
        AND month IS NOT NULL
    """)

    result_before_limit.show()

  

    # Timekeeping stop
    elapsed = perf_counter() - start
    print(f"QUERY_ELAPSED_SECONDS={elapsed:.3f}")


    # # employees_df = spark.read.csv(employees_path, schema=EMPLOYEES_SCHEMA)
    # result_df = (
    #     # Prefer built-in column expressions when possible.
    #     # Spark can optimize them better than Python-level custom code.
    #     employees_df.select("name", (col("salary") * 14).alias("yearly_income"))
    #     .orderBy(col("yearly_income").desc(), col("name"))
    # )

    # # collect() is safe because the teaching dataset is small.
    # results = [(row.name, row.yearly_income) for row in result_df.collect()]
    # for item in results:
    #     print(item)

    if output_path:
        if "://" in output_path:
            # A single CSV part is easier to inspect after a lab run.
            result_before_limit.coalesce(1).write.mode("overwrite").csv(output_path)
        else:
            write_local_csv_output(output_path, result_before_limit)
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
