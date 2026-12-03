{{ config(materialized="view") }}

-- `settings final = 1` instead of FINAL, which breaks the unit test fixture.
select
    org,
    course_key,
    actor_id,
    splitByString('/xblock/', object_id)[-1] as subsection_block_id,
    count() as grade_write_count,
    max(scaled_score) as highest_grade,
    argMax(scaled_score, emission_time) as latest_grade,
    min(emission_time) as first_graded_at,
    max(emission_time) as last_graded_at
from {{ ref("grading_events") }}
where
    verb_id = 'http://id.tincanapi.com/verb/earned'
    -- earned is also emitted for course grades (/course/... objects)
    and object_id like '%@sequential+block@%'
group by org, course_key, actor_id, subsection_block_id settings final = 1
