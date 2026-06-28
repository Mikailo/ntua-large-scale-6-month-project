from __future__ import annotations

import argparse
import os
import sys

from math import sin, cos, sqrt, atan2, radians
from time import perf_counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, regexp_replace
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, DoubleType
from pyspark.sql.functions import to_timestamp, year, month, row_number, udf
from pyspark.sql.window import Window
from pyspark.sql import functions as F

# Keep the Python executable the same on the driver and on Spark workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Explicit types keep the example deterministic and easy to compare with the RDD and SQL versions.

POLICE_SCHEMA = StructType([
    StructField("X", DoubleType(), True),
    StructField("Y", DoubleType(), True),
    StructField("FID", IntegerType(), True),
    StructField("DIVISION", StringType(), True),
    StructField("LOCATION", StringType(), True),
    StructField("PREC", IntegerType(), True),
])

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
    parser.add_argument("--stations", help="Explicit Station CSV path.")
    parser.add_argument("--output", help="Explicit output path.")
    parser.add_argument("--master", help="Optional Spark master.")
    return parser.parse_args()

def compare_distance(lat1_arg, lon1_arg, lat2_arg, lon2_arg) -> float:
    # Approximate radius of earth in km
    R = 6373.0

    lat1 = radians(lat1_arg)
    lon1 = radians(lon1_arg)
    lat2 = radians(lat2_arg)
    lon2 = radians(lon2_arg)

    dlon = lon2 - lon1
    dlat = lat2 - lat1

    a = sin(dlat / 2)**2 + cos(lat1) * cos(lat2) * sin(dlon / 2)**2
    c = 2 * atan2(sqrt(a), sqrt(1 - a))

    distance = R * c

    # print("Result: ", distance)
    # print("Should be: ", 278.546, "km")

    return distance
    
def compare_police_station_distance( stations, lat_crime, lon_crime)-> str:
    """
    This function returns a concated string wiht | in the middle, the division and distance to crime together
    """
    smallest_distance = None
    closest_station_it = -1
    for it, station in enumerate(stations):
        current_distance = compare_distance(station["Y"], station["X"], lat_crime, lon_crime)
        if smallest_distance is None:
            smallest_distance = current_distance
            closest_station_it = it
        elif current_distance < smallest_distance:
            smallest_distance = current_distance
            closest_station_it = it


    return "|".join([stations[closest_station_it]["DIVISION"], str(smallest_distance)])


def convert_to_parquet(spark, input_path, output_path):
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    df.write.mode("overwrite").parquet(output_path)
    print(f"Saved to: {output_path}")

def main() -> None:
    args = parse_args()

    crime_data_1019_path = args.data1019 or (
        build_path(args.base_path, "mydata/LA_Crime_Data_2010_2019.csv")
        if args.base_path
        else "mydata/LA_Crime_Data_2010_2019.csv"
    )

    #Without affecting local/remote get a parquet location for saving new file
    crime_data_1019_parquet_path = crime_data_1019_path.replace(".csv", ".parquet")

    crime_data_2025_path = args.data2025 or (
        build_path(args.base_path, "mydata/LA_Crime_Data_2020_2025.csv")
        if args.base_path
        else "mydata/LA_Crime_Data_2010_2019.csv"
    )

    #Without affecting local/remote get a parquet location for saving new file
    crime_data_2025_parquet_path = crime_data_2025_path.replace(".csv", ".parquet")

    stations_path = args.stations or (
        build_path(args.base_path, "mydata/LA_Police_Stations.csv")
        if args.base_path
        else "mydata/LA_Police_Stations.csv"
    )

    #Spark builder

    builder = SparkSession.builder.appName("DF query 3 execution")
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
        output_path = build_path(args.base_path, f"Exercise_Q4_DF_{spark.sparkContext.applicationId}")

    # Convert to Parquet
    crime_data_1019 = spark.read.csv(crime_data_1019_path, schema=CRIME_SCHEMA, header=True)
    crime_data_1019.write.mode("overwrite").parquet(crime_data_1019_parquet_path)
    crime_data_1019 = spark.read.parquet(crime_data_1019_parquet_path)
    
    
    crime_data_2025 = spark.read.csv(crime_data_2025_path, schema=CRIME_SCHEMA, header=True)
    crime_data_2025.write.mode("overwrite").parquet(crime_data_2025_parquet_path)
    crime_data_2025 = spark.read.parquet(crime_data_2025_parquet_path)

    #Reading Data

    # crime_data_1019 = spark.read.csv(crime_data_1019_path, schema=CRIME_SCHEMA,header=True)
    # crime_data_2025 = spark.read.csv(crime_data_2025_path, schema=CRIME_SCHEMA, header=True)
    police_stations = spark.read.csv(stations_path, schema=POLICE_SCHEMA, header=True)

    # # Degub prints
    # print("1 Print")
    # crime_data_1019.show()
    # crime_data_2025.show()
    # police_stations.show()
   
    # Combine Crime Data
    unioned_crime_data = crime_data_1019.union(crime_data_2025)
    
    # Convert stations to python object 
    police_stations_list = [row.asDict() for row in police_stations.collect()]

    # Decclaring it this way so to avoid passing non column object to udf function
    @F.udf(StringType())
    def compare_police_station_distance_udf(lat_crime, lon_crime):
        return compare_police_station_distance(police_stations_list, lat_crime, lon_crime)
                                           
    # All operations in order
    # Create a single column with closest station and distance to it per crime (doing it this way to avoid calling the function twice to make each column, since I think breaking it to two is a cheaper operation)
    # Split then to two columns
    # Group by new division column
    # Count and average in new columns per new grouping
    # Order descending 

        # Timekeeping start
    start = perf_counter()

    closest_combined = unioned_crime_data \
        .withColumn(    
        "station-distance", 
        compare_police_station_distance_udf(col("LAT"), col("LON")) ) \
        .withColumn("division", F.split(col("station-distance"), r"\|").getItem(0)) \
        .withColumn("distance_to_station", F.split(col("station-distance"), r"\|").getItem(1).cast("double")) \
        .drop("station-distance") \
        .groupBy("division") \
        .agg(
            F.count("*").alias("#"), # Count the crimes per station 
            F.avg("distance_to_station").alias("average_distance") #Compute Average Distance
        ) \
        .orderBy(col("#").desc())

    
    # Degub prints 
    print("3 Print")
    closest_combined.show()


    # Timekeeping stop
    elapsed = perf_counter() - start
    print(f"QUERY_ELAPSED_SECONDS={elapsed:.3f}")

    
    # closest_combined.explain("formatted")


    # if output_path:
    #     if "://" in output_path:
    #         # A single CSV part is easier to inspect after a lab run.
    #         closest_combined.coalesce(1).write.mode("overwrite").csv(output_path)
    #     else:
    #         write_local_csv_output(output_path, closest_combined)
    #     print(f"Saved to: {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()
