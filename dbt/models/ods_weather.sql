{{ config(
    alias='weather',
    materialized='incremental',
    unique_key=['city', 'dt'],
    indexes=[{'columns': ['city', 'dt'], 'unique': true}]
) }}

select distinct on (city, dt)
    city, dt, lat, lon, temp, feels_like, pressure, humidity,
    clouds, wind_speed, weather_description, loaded_at
from {{ ref('stg_weather') }}
order by city, dt, loaded_at desc, row_num desc
