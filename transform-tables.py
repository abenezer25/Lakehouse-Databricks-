# Databricks notebook source
# DBTITLE 1,Cell 1
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, IntegerType, DoubleType

# Helper to infer schema from a sample row
def infer_and_parse(df):
    sample_json = df.select("raw_json").limit(1).collect()[0][0]
    inferred_schema = spark.range(1).select(F.schema_of_json(F.lit(sample_json)).alias("schema")).collect()[0][0]
    df_parsed = df.withColumn("parsed", F.from_json(F.col("raw_json"), inferred_schema))
    return df_parsed

def transform_flights(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.flight_date").cast("date").alias("flight_date"),
        F.col("parsed.flight_status"),
        F.col("parsed.departure.iata").alias("departure_iata"),
        F.col("parsed.departure.icao").alias("departure_icao"),
        F.col("parsed.departure.timezone").alias("departure_timezone"),
        F.col("parsed.departure.terminal").alias("departure_terminal"),
        F.col("parsed.departure.scheduled").cast(TimestampType()).alias("departure_scheduled_time"),
        F.col("parsed.departure.airport").alias("departure_airport_name"),
        F.col("parsed.arrival.airport").alias("arrival_airport_name"),
        F.col("parsed.arrival.timezone").alias("arrival_timezone"),
        F.col("parsed.arrival.terminal").alias("arrival_terminal"),
        F.col("parsed.arrival.iata").alias("arrival_iata"),
        F.col("parsed.arrival.icao").alias("arrival_icao"),
        F.col("parsed.arrival.scheduled").cast(TimestampType()).alias("arrival_scheduled_time"),
        F.col("parsed.airline.icao").alias("airline_icao"),
        F.col("parsed.airline.name").alias("airline_name"),
        F.col("parsed.airline.iata").alias("airline_iata"),
        F.col("parsed.aircraft.icao24").alias("aircraft_hex_code"),
        F.col("parsed.flight.number").alias("flight_number"),
        F.col("parsed.flight.iata").alias("flight_iata"),
        F.col("parsed.flight.icao").alias("flight_icao"),
    )

def transform_airlines(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.airline_name"),
        F.col("parsed.iata_code").alias("airline_iata"),
        F.col("parsed.icao_code").alias("airline_icao"),
        F.col("parsed.fleet_size").cast(IntegerType()).alias("fleet_size"),
        F.col("parsed.fleet_average_age").cast(DoubleType()).alias("fleet_average_age"),
        F.col("parsed.country_iso2"),
        F.col("parsed.status")
    )

def transform_airports(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.airport_name"),
        F.col("parsed.iata_code").alias("airport_iata"),
        F.col("parsed.icao_code").alias("airport_icao"),
        F.col("parsed.latitude").cast(DoubleType()).alias("latitude"),
        F.col("parsed.longitude").cast(DoubleType()).alias("longitude"),
        F.col("parsed.country_iso2"),
        F.col("parsed.city_iata_code"),
        F.col("parsed.timezone")
    )

def transform_airplanes(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.registration_number"),
        F.col("parsed.model_name"),
        F.col("parsed.icao_code_hex").alias("aircraft_hex_code"),
        F.col("parsed.plane_age").cast(IntegerType()).alias("plane_age"),
        F.col("parsed.engines_count").cast(IntegerType()).alias("engines_count"),
        F.col("parsed.engines_type"),
        F.col("parsed.delivery_date"),
        F.col("parsed.first_flight_date")
    )

def transform_aircraft_types(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.iata_code").alias("aircraft_type_iata"),
        F.col("parsed.aircraft_name")
    ).dropDuplicates(["aircraft_type_iata"])

def transform_cities(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.city_name"),
        F.col("parsed.iata_code").alias("city_iata"),
        F.col("parsed.country_iso2"),
        F.col("parsed.timezone")
    ).dropDuplicates(["city_iata"])

def transform_countries(df):
    df_parsed = infer_and_parse(df)
    return df_parsed.select(
        F.col("parsed.country_name"),
        F.col("parsed.country_iso2"),
        F.col("parsed.continent"),
        F.col("parsed.currency_name"),
        F.col("parsed.population").cast(IntegerType()).alias("population")
    ).dropDuplicates(["country_iso2"])

pipeline_map = {
    "workspace.bronze.aviationstack_flights": transform_flights,
    "workspace.bronze.aviationstack_airlines": transform_airlines,
    "workspace.bronze.aviationstack_airports": transform_airports,
    "workspace.bronze.aviationstack_airplanes": transform_airplanes,
    "workspace.bronze.aviationstack_aircraft_types": transform_aircraft_types,
    "workspace.bronze.aviationstack_cities": transform_cities,
    "workspace.bronze.aviationstack_countries": transform_countries
}

for bronze_table, transform_func in pipeline_map.items():
    df_raw = spark.table(bronze_table)
    df_silver = transform_func(df_raw)
    silver_table_name = bronze_table.replace("bronze", "silver")
    df_silver.write.format("delta").mode("overwrite").saveAsTable(silver_table_name)
