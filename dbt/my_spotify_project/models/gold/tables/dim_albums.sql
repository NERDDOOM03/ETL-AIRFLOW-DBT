{{ config(materialized='table') }}
select distinct album_id, album_name
from {{ source('silver','tracks_silver') }}   