select *
from {{ ref('stg_weather') }}
where city is null or city !~ '[^[:space:]]'
   or dt is null or temp is null or lat is null or lon is null
