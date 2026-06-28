from __future__ import annotations

import argparse
import os
import sys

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

# GEOJSON_FIELDS_SCHEMA = StructType([
#     StructField("OBJECTID", IntegerType(), True),
#     StructField("State", StringType(), True),
#     StructField("COUNTY", StringType(), True),
#     StructField("CT20", StringType(), True),
#     StructField("BG20", StringType(), True),
#     StructField("CB20", StringType(), True),
#     StructField("CTCB20", StringType(), True),
#     StructField("FEAT_TYPE", StringType(), True),
#     StructField("FIP20", StringType(), True),
#     StructField("BGFIP20", StringType(), True),
#     StructField("CITY", StringType(), True),
#     StructField("COMM", StringType(), True),
#     StructField("CITYCOMM", StringType(), True),
#     StructField("ZCTA20", StringType(), True),
#     StructField("HD22", IntegerType(), True),
#     StructField("HD_NAME", StringType(), True),
#     StructField("SPA22", IntegerType(), True),
#     StructField("SPA_NAME", StringType(), True),
#     StructField("SUP21", StringType(), True),
#     StructField("SUP_LABEL", StringType(), True),
#     StructField("POP20", IntegerType(), True),
#     StructField("HOUSING20", IntegerType(), True),
#     StructField("FIP_CURRENT", StringType(), True),
#     StructField("BG20FIP_CURRENT", StringType(), True),
#     StructField("CITY_CURRENT", StringType(), True),
#     StructField("COMM_CURRENT", StringType(), True),
#     StructField("CITYCOMM_CURRENT", StringType(), True),
# ])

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
    spark.sparkContext.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(args.base_path, f"Exercise_Q3_DF_{spark.sparkContext.applicationId}")


    #Reading Data

    # censusfields = spark.read.csv(censusfieldspath, schema=GEOJSON_FIELDS_SCHEMA)
    income = spark.read.csv(incomepath, schema=INCOME_SCHEMA, header=True, sep=";")

    blocks_df = (
    spark.read
    .option("multiLine", "true")
    .json(geojson_path)
    ).selectExpr("explode(features) as features") \
    .select("features.*")

    flattened_blocks_df = blocks_df.select(
        [
            F.col(f"properties.{col_name}").alias(col_name)
            for col_name in blocks_df.schema["properties"].dataType.fieldNames()
        ]
        + ["geometry"]
    ).drop("properties").drop("type")

    # Degub prints
    # print("1 Print")
    # income.show()
    # flattened_blocks_df.show()

    income = income.withColumn(
        "Estimated Median Income",
        regexp_replace(col("Estimated Median Income"), "[$,]", "").cast("double")
    )

    population_per_zip = flattened_blocks_df.groupBy("ZCTA20").agg(F.sum("POP20").alias("total_population"))



    # combined_df = population_per_zip.join(income, (population_per_zip["ZCTA20"] == income["Zip Code"]), how="inner")
    combined_df = population_per_zip.hint("SHUFFLE_REPLICATE_NL").join(income, (population_per_zip["ZCTA20"] == income["Zip Code"]), how="inner")

    # combined_df = flattened_blocks_df.join(income, (flattened_blocks_df["CITYCOMM"] == income["Community"]) & (flattened_blocks_df["ZCTA20"] == income["Zip Code"]), how="inner")

    # Degub prints
    print("2 Print")
    # combined_df.show()
    combined_df.explain("formatted")
   
    # Timekeeping start
    start = perf_counter()

    #Create new year, month column using to_+timestamp function and count the crime total
    result_average_income = (
        combined_df
        .withColumn("per_capita_income", col("Estimated Median Income") / col("total_population"))
        .select("ZCTA20", "total_population", "Estimated Median Income", "per_capita_income")
        .orderBy(col("per_capita_income").desc())
    )
    result_average_income.collect()
    # Degub prints 
    # print("3 Print")
    result_average_income.show()

  

    # Timekeeping stop
    elapsed = perf_counter() - start
    print(f"QUERY_ELAPSED_SECONDS={elapsed:.3f}")

    if output_path:
        if "://" in output_path:
            # A single CSV part is easier to inspect after a lab run.
            result_average_income.coalesce(1).write.mode("overwrite").csv(output_path)
        else:
            write_local_csv_output(output_path, result_average_income)
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
