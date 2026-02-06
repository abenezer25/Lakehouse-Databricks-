# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.gold.dim_locations AS
# MAGIC SELECT 
# MAGIC     ap.airport_iata,
# MAGIC     ap.airport_name,
# MAGIC     ct.city_name,
# MAGIC     co.country_name,
# MAGIC     co.continent,
# MAGIC     ap.timezone,
# MAGIC     ap.latitude,
# MAGIC     ap.longitude
# MAGIC FROM workspace.silver.aviationstack_airports ap
# MAGIC LEFT JOIN workspace.silver.aviationstack_cities ct ON ap.city_iata_code = ct.city_iata
# MAGIC LEFT JOIN workspace.silver.aviationstack_countries co ON ap.country_iso2 = co.country_iso2;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.gold.fact_flights_master AS
# MAGIC SELECT 
# MAGIC     f.flight_date,
# MAGIC     f.flight_number,
# MAGIC     f.flight_status,
# MAGIC     al.airline_name,
# MAGIC     al.fleet_size,
# MAGIC     p.model_name AS aircraft_model,
# MAGIC     p.plane_age,
# MAGIC     -- Departure Info
# MAGIC     dep.airport_name AS origin_airport,
# MAGIC     dep.city_name AS origin_city,
# MAGIC     dep.country_name AS origin_country,
# MAGIC     f.departure_scheduled_time,
# MAGIC     -- Arrival Info
# MAGIC     arr.airport_name AS dest_airport,
# MAGIC     arr.city_name AS dest_city,
# MAGIC     arr.country_name AS dest_country,
# MAGIC     f.arrival_scheduled_time
# MAGIC FROM workspace.silver.aviationstack_flights f
# MAGIC LEFT JOIN workspace.silver.aviationstack_airlines al ON f.airline_icao = al.airline_icao
# MAGIC LEFT JOIN workspace.silver.aviationstack_airplanes p ON f.aircraft_hex_code = p.aircraft_hex_code
# MAGIC LEFT JOIN workspace.gold.dim_locations dep ON f.departure_iata = dep.airport_iata
# MAGIC LEFT JOIN workspace.gold.dim_locations arr ON f.arrival_iata = arr.airport_iata;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.gold.agg_airline_performance AS
# MAGIC SELECT 
# MAGIC     airline_name,
# MAGIC     COUNT(flight_number) AS total_flights,
# MAGIC     AVG(plane_age) AS avg_fleet_age,
# MAGIC     COUNT(DISTINCT dest_city) AS total_destinations_served
# MAGIC FROM workspace.gold.fact_flights_master
# MAGIC GROUP BY airline_name
# MAGIC ORDER BY total_flights DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Physically organize data by date for faster filtering
# MAGIC OPTIMIZE workspace.gold.fact_flights_master 
# MAGIC ZORDER BY (flight_date);
# MAGIC
# MAGIC -- Update statistics for the query optimizer
# MAGIC ANALYZE TABLE workspace.gold.fact_flights_master COMPUTE STATISTICS;
