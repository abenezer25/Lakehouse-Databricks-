# Databricks notebook source
# DBTITLE 1,Save raw JSON to bronze table
import requests
import json

params = {
  'access_key': '087ab78af19093b8c0ceb350893346d2'
}

api_result = requests.get('https://api.aviationstack.com/v1/aircraft_types', params)
api_response = api_result.json()

data = api_response.get('data', [])

# Serialize each record to a JSON string
json_rows = [(json.dumps(item),) for item in data]

df = spark.createDataFrame(json_rows, ['raw_json'])
df.write.mode('overwrite').saveAsTable('bronze.aviationstack_aircraft_types')
