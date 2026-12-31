{% snapshot snap_dim_stations %}

{{
    config(
        unique_key='station_id',
        strategy='check',
        check_cols=['space_id', 'site_id', 'cluster_id', 'timezone']
    )
}}

SELECT
    station_id,
    space_id,
    site_id,
    cluster_id,
    timezone
FROM {{ ref('dim_stations') }}

{% endsnapshot %}
