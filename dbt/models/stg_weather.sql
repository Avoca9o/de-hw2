{{ config(materialized='ephemeral') }}

select
    trim(payload->>'city') as city,
    to_timestamp((payload->>'dt')::bigint) as dt,
    (payload->>'lat')::double precision as lat,
    (payload->>'lon')::double precision as lon,
    (payload->>'temp')::double precision as temp,
    (payload->>'feels_like')::double precision as feels_like,
    (payload->>'pressure')::integer as pressure,
    (payload->>'humidity')::smallint as humidity,
    (payload->>'clouds')::smallint as clouds,
    (payload->>'wind_speed')::double precision as wind_speed,
    payload #>> '{weather,0,description}' as weather_description,
    loaded_at,
    row_num
from {{ source('stg', 'weather') }}
{% if execute and not flags.FULL_REFRESH %}
    {% set ods = adapter.get_relation(database=target.database, schema=target.schema, identifier='weather') %}
    {% if ods %}
where loaded_at > (select coalesce(max(loaded_at), '-infinity') from {{ ods }})
    {% endif %}
{% endif %}
