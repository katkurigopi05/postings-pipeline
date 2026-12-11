-- Mart model: daily demand and average midpoint salary per skill.
-- Exported to Parquet by databricks/export_mart.py for 7-day moving averages.

with exploded_skills as (
    select
        p.event_id,
        p.posted_date,
        p.salary_mid_usd,
        lower(trim(skill.value)) as skill
    from {{ ref('stg_postings') }} as p
    cross join lateral jsonb_array_elements_text(p.skills) as skill(value)
)

select
    posted_date::text || '::' || skill as skill_day_key,
    posted_date,
    skill,
    count(distinct event_id) as posting_count,
    round(avg(salary_mid_usd), 2) as avg_salary_mid_usd
from exploded_skills
where skill <> ''
group by posted_date, skill
order by posted_date, posting_count desc, skill
