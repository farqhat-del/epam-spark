# Restaurant + Weather ETL (Spark)

ETL pipeline:

- reads restaurant CSV
- geocodes missing coordinates
- generates geohash (4 chars)
- joins with weather data
- saves result in Parquet (partitioned)

## Structure

/data
  /source
    /restaurant_csv
    /Weather
  /output

## Requirements

- Docker
- Spark image: cluster-apache-spark:3.5.3
- API key for OpenCage (optional)

## Run

```bash
docker-compose up -d
docker exec -it spark-master bash
spark-submit src/main.py