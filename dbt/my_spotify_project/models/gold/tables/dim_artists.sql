{{ config(materialized='table') }}
select distinct artist_id, artist_name, popularity as artist_popularity, genres as artist_genres
from {{ source('silver','artists_silver') }}
where artist_id is not null