-- One row per learner and problem. Counts every submit, retries included, and compares
-- the learner with every learner in the course who submitted the problem.
-- A view, so the coursewide values always cover the whole course; it replaces a
-- materialized view, whose trigger view is dropped here.
{{
    config(
        materialized="view",
        pre_hook=[
            "drop view if exists {{ this.schema }}.dim_problem_coursewide_avg_mv {{ on_cluster() }}",
        ],
    )
}}

with
    learner_submits as (
        -- uniqExact on event_id skips problem_events rows not merged yet.
        select
            org,
            course_key,
            problem_id,
            actor_id,
            any(object_id) as object_id,
            uniqExactIf(event_id, success) as correct_submits,
            uniqExactIf(event_id, not success) as incorrect_submits,
            uniqExact(event_id) as total_submits
        from {{ ref("problem_events") }}
        where verb_id = 'https://w3id.org/xapi/acrossx/verbs/evaluated'
        group by org, course_key, problem_id, actor_id
    ),
    coursewide_submits as (
        select
            org,
            course_key,
            problem_id,
            avg(correct_submits) as avg_correct_submits,
            avg(incorrect_submits) as avg_incorrect_submits,
            sum(correct_submits) / sum(total_submits) as percent_correct
        from learner_submits
        group by org, course_key, problem_id
    )
select
    learner_submits.org as org,
    learner_submits.course_key as course_key,
    blocks.course_order as course_order,
    concat(
        '<a href="',
        learner_submits.object_id,
        '" target="_blank">',
        blocks.display_name_with_location,
        '</a>'
    ) as problem_link,
    blocks.graded as graded,
    learner_submits.actor_id as actor_id,
    learner_submits.problem_id as problem_id,
    cast(
        coursewide_submits.avg_correct_submits as Float32
    ) as avg_correct_attempts_coursewide,
    cast(
        coursewide_submits.avg_incorrect_submits as Float32
    ) as avg_incorrect_attempts_coursewide,
    cast(coursewide_submits.percent_correct as Float32) as coursewide_percent_correct,
    learner_submits.correct_submits as correct_attempts_by_learner,
    learner_submits.incorrect_submits as incorrect_attempts_by_learner,
    cast(
        learner_submits.correct_submits / learner_submits.total_submits as Float32
    ) as selected_learner_percent_correct,
    cast(
        learner_submits.incorrect_submits / learner_submits.total_submits as Float32
    ) as selected_learner_percent_incorrect
from learner_submits
join
    coursewide_submits
    on learner_submits.org = coursewide_submits.org
    and learner_submits.course_key = coursewide_submits.course_key
    and learner_submits.problem_id = coursewide_submits.problem_id
left join
    {{ ref("dim_course_blocks") }} blocks
    on learner_submits.course_key = blocks.course_key
    and learner_submits.problem_id = blocks.block_id
