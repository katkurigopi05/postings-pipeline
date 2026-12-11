-- Staging model: standardize types, trim strings, and derive analytics fields
-- directly from raw.postings without altering business granularity (1 row = 1 posting).

with source_postings as (
    select
        event_id,
        role,
        title,
        company,
        city,
        work_mode,
        skills,
        salary_min_usd,
        salary_max_usd,
        posted_at,
        ingested_source,
        loaded_at
    from {{ source('raw', 'postings') }}
)

select
    trim(event_id) as event_id,
    lower(trim(role)) as role,
    trim(title) as title,
    trim(company) as company,
    trim(city) as city,
    lower(trim(work_mode)) as work_mode,
    skills,
    salary_min_usd::integer as salary_min_usd,
    salary_max_usd::integer as salary_max_usd,
    ((salary_min_usd + salary_max_usd) / 2.0)::numeric(10, 2) as salary_mid_usd,
    posted_at,
    (posted_at at time zone 'UTC')::date as posted_date,
    trim(ingested_source) as ingested_source,
    loaded_at
from source_postings
where event_id is not null
  and posted_at is not null
