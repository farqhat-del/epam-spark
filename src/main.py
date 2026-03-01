from __future__ import annotations

import os
import requests
import geohash2
from typing import Optional, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, first


# CONFIG

BASE_PATH = os.getenv("BASE_PATH", "/app/data")

RESTAURANTS_PATH = os.path.join(BASE_PATH, "source", "restaurant_csv")
WEATHER_PATH = os.path.join(BASE_PATH, "source", "Weather")
OUTPUT_PATH = os.path.join(BASE_PATH, "output", "enriched_restaurants")

OPENCAGE_API_KEY = os.getenv("OPENCAGE_API_KEY")
USE_GEOCODING_API = bool(OPENCAGE_API_KEY)

GEOCODE_URL = "https://api.opencagedata.com/geocode/v1/json"



# SPARK


def create_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )




# GEOCODING (batch-friendly)



def fetch_coordinates(address: str) -> Optional[Tuple[float, float]]:
    if not USE_GEOCODING_API or not address:
        return None

    try:
        resp = requests.get(
            GEOCODE_URL,
            params={"q": address, "key": OPENCAGE_API_KEY, "limit": 1},
            timeout=5
        )
        resp.raise_for_status()

        results = resp.json().get("results", [])
        if not results:
            return None

        geo = results[0]["geometry"]
        return geo.get("lat"), geo.get("lng")

    except Exception:
        return None


def batch_geocode(df: DataFrame) -> DataFrame:
    rows = df.filter(col("latitude").isNull() | col("longitude").isNull()).collect()
    updates = {}

    for row in rows:
        coords = fetch_coordinates(row["address"])
        if coords:
            updates[row["id"]] = coords

    def fill(row):
        if row["id"] in updates:
            lat, lon = updates[row["id"]]
            row["latitude"] = lat
            row["longitude"] = lon
        return row

    return df.rdd.map(fill).toDF()




# GEOHASH



def geohash_4(lat: float, lon: float) -> Optional[str]:
    return geohash2.encode(lat, lon, precision=4) if lat and lon else None



# READ



def read_restaurants(spark: SparkSession) -> DataFrame:
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(RESTAURANTS_PATH)
    )


def read_weather(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(WEATHER_PATH)




# TRANSFORM



def prepare_restaurants(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "geohash_4",
        geohash2.encode(col("latitude"), col("longitude"), precision=4)
    )


def prepare_weather(df: DataFrame) -> DataFrame:
    df_geo = df.withColumn(
        "geohash_4",
        geohash2.encode(col("latitude"), col("longitude"), precision=4)
    ).filter(col("geohash_4").isNotNull())

    return (
        df_geo
        .dropDuplicates(["geohash_4"])
        .groupBy("geohash_4")
        .agg(
            first("temperature").alias("temperature"),
            first("humidity").alias("humidity"),
            first("pressure").alias("pressure")
        )
    )


def join_data(rest: DataFrame, weather: DataFrame) -> DataFrame:
    return rest.join(weather, on="geohash_4", how="left")




# WRITE



def write_output(df: DataFrame) -> None:
    df.write.mode("overwrite").partitionBy("geohash_4").parquet(OUTPUT_PATH)




# MAIN



def main():
    spark = create_spark("Enrichment")

    try:
        restaurants = read_restaurants(spark)
        weather = read_weather(spark)

        if USE_GEOCODING_API:
            restaurants = batch_geocode(restaurants)

        rest_p = prepare_restaurants(restaurants)
        weather_p = prepare_weather(weather)

        final = join_data(rest_p, weather_p)
        write_output(final)

        print(" Done:", OUTPUT_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()