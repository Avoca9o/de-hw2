select *
from {{ ref('stg_weather') }}
where humidity not between 0 and 100
   or clouds not between 0 and 100
   or wind_speed < 0 or pressure <= 0
