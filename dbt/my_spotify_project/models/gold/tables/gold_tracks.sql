{{ config(materialized='table') }}
select distinct track_id, track_name, track_popularity, album_id
from {{ source('silver','tracks_silver') }} 