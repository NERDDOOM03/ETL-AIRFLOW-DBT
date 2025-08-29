{{ config(materialized='table') }}
select distinct track_id, artist_id
from {{ source('silver','tracks_silver') }} 