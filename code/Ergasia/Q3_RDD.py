from __future__ import annotations

import argparse
import os
import sys
import json

from time import perf_counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, regexp_replace
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from pyspark.sql.functions import to_timestamp, year, month, row_number
from pyspark.sql.window import Window
from pyspark.sql import functions as F

# Keep the Python executable the same on the driver and on Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Explicit types keep the example deterministic and easy to compare with the RDD and SQL versions.
INCOME_SCHEMA = StructType([
    StructField("Zip Code", IntegerType(), True),
    StructField("Community", StringType(), True),
    StructField("Estimated Median Income", StringType(), True),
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
    parser.add_argument("--income", help="Explicit income csv path.")
    parser.add_argument("--geojson", help="Explicit geojson path.")
    parser.add_argument("--output", help="Explicit output path.")
    parser.add_argument("--master", help="Optional Spark master.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    incomepath = args.income or (
        build_path(args.base_path, "mydata/LA_income_2021.csv")
        if args.base_path
        else "mydata/LA_income_2021.csv"
    )

    geojson_path = args.geojson or (
        build_path(args.base_path, "mydata/LA_Census_Blocks_2020.geojson")
        if args.base_path
        else "mydata/LA_Census_Blocks_2020.geojson"
    )

    #Spark builder

    builder = SparkSession.builder.appName("DF query 3 execution")
    # The same script can be reused locally or through spark-submit on a cluster.
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in incomepath:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    sc = spark.sparkContext
    spark.sparkContext.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(args.base_path, f"Exercise_Q3_DF_{spark.sparkContext.applicationId}")


    #Reading Data

    income_raw = sc.textFile(incomepath)
    income_header = income_raw.first()
    income_rdd = (
        income_raw
        .filter(lambda line: line != income_header)
        .map(lambda line: line.strip().strip("'"))  # strip outer single quotes first
        .map(lambda line: line.split(";"))
        .filter(lambda row: row[2].strip().startswith("$"))  # keep only rows with actual income values
        .map(lambda row: (
            row[0].strip(),
            float(row[2].strip().replace("$", "").replace(",", ""))
        ))
    )

    # print("1 Print - Income sample:")
    # print(income_rdd.take(5))

    print(income_raw.filter(lambda line: line != income_header).map(lambda line: repr(line)).take(3))
    # spark.stop()
    # return 
    geojson_raw = sc.wholeTextFiles(geojson_path)
    blocks_rdd = (
        geojson_raw
        .flatMap(lambda kv: json.loads(kv[1])["features"])
        # (zip_code, population)
        .map(lambda feature: (
            feature["properties"]["ZCTA20"],
            int(feature["properties"]["POP20"] or 0)
        ))
    )

    # Degub prints
    # print("2 Print - Blocks sample:")
    # print(blocks_rdd.take(5))

    # income = income.withColumn(
    #     "Estimated Median Income",
    #     regexp_replace(col("Estimated Median Income"), "[$,]", "").cast("double")
    # )

    population_per_zip = blocks_rdd.reduceByKey(lambda a, b: a + b)

    # Degub prints
    # print("3 Print")
    # print(population_per_zip.take(5))
   
    # Timekeeping start
    start = perf_counter()

    #Create new year, month column using to_+timestamp function and count the crime total
    result = (
        population_per_zip
        .join(income_rdd)
        # (zip, (total_population, median_income))
        .map(lambda row: (
            row[0],                        # zip
            row[1][0],                     # total_population
            row[1][1],                     # median_income
            row[1][1] / row[1][0]          # per_capita_income
        ))
        .sortBy(lambda row: row[3], ascending=False)
    )
  
    # Timekeeping stop
    elapsed = perf_counter() - start
    print(f"QUERY_ELAPSED_SECONDS={elapsed:.3f}")

     # Degub prints 
    print("3 Print")
    for row in result.take(20):
        print(row)


    if output_path:
        if "://" in output_path:
            # A single CSV part is easier to inspect after a lab run.
            result.coalesce(1).saveAsTextFile(output_path)
        else:
            write_local_csv_output(output_path, result.collect())
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
