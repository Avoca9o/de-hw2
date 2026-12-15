select *
from {{ ref('stg_weather') }}
where lat not between -90 and 90 or lon not between -180 and 180
