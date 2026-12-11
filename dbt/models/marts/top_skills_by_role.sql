-- Mart model: ranked skill demand per engineering role, including share of
-- postings within each role that mention the skill.

with role_totals as (
    select
        role,
        count(distinct event_id) as total_role_postings
    from {{ ref('stg_postings') }}
    group by role
),

exploded_skills as (
    select
        p.event_id,
        p.role,
        p.salary_mid_usd,
        lower(trim(skill.value)) as skill
    from {{ ref('stg_postings') }} as p
    cross join lateral jsonb_array_elements_text(p.skills) as skill(value)
),

role_skill_counts as (
    select
        role,
        skill,
        count(distinct event_id) as posting_count,
        round(avg(salary_mid_usd), 2) as avg_salary_mid_usd
    from exploded_skills
    where skill <> ''
    group by role, skill
)

select
    c.role || '::' || c.skill as role_skill_key,
    c.role,
    c.skill,
    c.posting_count,
    t.total_role_postings,
    round(c.posting_count::numeric / nullif(t.total_role_postings, 0), 4) as share_of_role_postings,
    c.avg_salary_mid_usd,
    row_number() over (
        partition by c.role
        order by c.posting_count desc, c.skill asc
    ) as skill_rank
from role_skill_counts as c
inner join role_totals as t
    on c.role = t.role
order by c.role, skill_rank
