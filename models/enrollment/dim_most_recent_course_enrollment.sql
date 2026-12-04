-- One row per learner x course run with the latest dumped state of the learner's
-- enrollment, from the event sink rather than from xAPI events: a learner who
-- enrolled before xAPI collection started has no `registered` event, so
-- dim_most_recent_enrollment leaves them out. The column names follow
-- dim_most_recent_enrollment, so a query can use either model.
-- actor_id is the learner's xAPI actor id, written by the sink itself, so this
-- works the same with ASPECTS_ENABLE_PII on or off.
-- A view that keeps the latest dump with argMax: course_enrollment is a
-- ReplacingMergeTree on time_last_dumped, but parts that haven't merged yet still
-- hold older dumps.
-- The sink always writes an actor_id; the actor_id != '' filter only guards
-- against rows written some other way.
{{
    config(
        materialized="view",
        schema=env_var("ASPECTS_EVENT_SINK_DATABASE", "event_sink"),
    )
}}
with
    latest_enrollments as (
        select
            course_key,
            actor_id,
            argMax(is_active, time_last_dumped) as is_active,
            argMax(mode, time_last_dumped) as mode,
            argMax(created, time_last_dumped) as created,
            -- Not aliased time_last_dumped: ClickHouse would resolve the argMax
            -- calls above to this max(), an aggregate inside an aggregate.
            max(time_last_dumped) as last_dumped
        from {{ source("event_sink", "course_enrollment") }}
        where actor_id != ''
        group by course_key, actor_id
    )
select
    coalesce(
        get_org_from_course_url(enrollments.course_key),
        get_org_from_ccx_course_url(enrollments.course_key),
        ''
    ) as org,
    enrollments.course_key as course_key,
    enrollments.actor_id as actor_id,
    if(enrollments.is_active, 'registered', 'unregistered') as enrollment_status,
    enrollments.mode as enrollment_mode,
    parseDateTime64BestEffort(enrollments.created, 6) as created,
    toDateTime64(enrollments.last_dumped, 6) as time_last_dumped
from latest_enrollments as enrollments
