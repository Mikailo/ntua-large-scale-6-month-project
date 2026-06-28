from __future__ import annotations

import argparse
import os
import sys
import csv

from io import StringIO
from time import perf_counter
from pyspark.sql import SparkSession

# Keep the Python executable the same on the driver and on Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def build_path(base_path: str, relative_path: str) -> str:
    return f"{base_path.rstrip('/')}/{relative_path.lstrip('/')}"


def write_local_text_output(output_path: str, rows: list[tuple[int, str, int, int]]) -> None:
    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, "part-00000")
    with open(output_file, "w", encoding="utf-8") as file_handle:
        for row in rows:
            file_handle.write(f"{row}\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Find the 5 employees with the lowest salary using RDDs.",
    )
    parser.add_argument("--base-path", help="Base path that contains examples/ and the default output location.")
    parser.add_argument("--data1019", help="Explicit crime 1 CSV path.")
    parser.add_argument("--data2025", help="Explicit crime 2 CSV path.")
    parser.add_argument("--output", help="Explicit output path.")
    parser.add_argument("--master", help="Optional Spark master.")
    return parser.parse_args()

def parse_csv_line(line):
    return next(csv.reader(StringIO(line)))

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

    builder = SparkSession.builder.appName("RDD query 1 execution")
    # The same script can run either:
    # - locally for practice
    # - remotely when spark-submit injects cluster settings
    if args.master:
        builder = builder.master(args.master)
        if args.master.startswith("local"):
            builder = builder.config("spark.submit.deployMode", "client")
    elif "://" not in crime_data_1019_path:
        builder = builder.master("local[*]").config("spark.submit.deployMode", "client")

    spark = builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    output_path = args.output
    if output_path is None and args.base_path:
        output_path = build_path(args.base_path, f"Exercise_Q1_RDD_{sc.applicationId}")

    # RDD CSV handling is manual: each line starts as plain text and we split it ourselves.
    # header_1019 = crime_data_1019_path.first()
    crime_data_1019 = sc.textFile(crime_data_1019_path).map(parse_csv_line)

    crime_data_2025 = sc.textFile(crime_data_2025_path).map(parse_csv_line)

    # crime_data_1019 = sc.textFile(crime_data_1019_path).map(lambda line: line.split(","))
    # # header_2025 = crime_data_2025_path.first()
    # crime_data_2025 = sc.textFile(crime_data_2025_path).map(lambda line: line.split(","))

    #Debug prints
    # print("1")
    # print(crime_data_1019.take(5))

    #Format value by striping " , filter by value of street and keep only time from each row
    crime_data_1019_filtered = crime_data_1019.filter(lambda row: row[15].strip().strip('"') == "STREET").map(lambda row: (row[3].strip().strip('"')))
    crime_data_2025_filtered = crime_data_2025.filter(lambda row: row[15].strip().strip('"') == "STREET").map(lambda row: (row[3].strip().strip('"')))

    #Debug prints
    # print("1.5")
    # print(crime_data_1019_filtered.take(5))

    #Combine two datasets
    unionened_crime_data_filtered = crime_data_1019_filtered.union(crime_data_2025_filtered)

    #Debug prints
    # print("2")
    # print(unionened_crime_data_filtered.take(5))

    #TimeKeeping Start
    start = perf_counter()

    unioned_crime_data_filtered_transformed = unionened_crime_data_filtered.map(lambda row: int(row)).map(lambda time: "Morning" if 500 <= time <= 1159 else
                  "Afternoon" if 1200 <= time <= 1659 else
                  "Evening" if 1700 <= time <= 2059 else
                  "Night").countByValue()          #transorm to int and check time
    
    #Timekeeping stop
    elapsed = perf_counter() - start
    print(f"QUERY_ELAPSED_SECONDS={elapsed:.3f}")

    #Debug prints
    # print("3")
    # print(unioned_crime_data_filtered_transformed)
    # print(type(unioned_crime_data_filtered_transformed))

    #Sorting Time of Day
    sorted_output= sorted(unioned_crime_data_filtered_transformed.items(), key=lambda x: x[1], reverse=True)
    print(sorted_output)

    #Saving Output
    if output_path:
        if "://" in output_path:
            # Parallelizing the tiny final answer is fine for lab-sized outputs.
            sc.parallelize(sorted_output, 1).saveAsTextFile(output_path)
        else:
            write_local_text_output(output_path, sorted_output)
        print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()