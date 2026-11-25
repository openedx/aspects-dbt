-- One row per learner x competency criterion with the learner's latest status on
-- it: Demonstrated (30) or AttemptedNotDemonstrated (10). openedx-core only raises
-- it, and judges the learner's current subsection grade against the criterion's
-- rule at grading time.
-- No row means the status is not available: openedx-core has not judged the learner
-- on the criterion, or the row has not reached ClickHouse yet (dump_data_to_clickhouse
-- --object student_competency_criterion_status).
-- The key dedups per learner and criterion: its course and competency never change.
-- ReplacingMergeTree(time_last_dumped) keeps the latest dump per key only after a
-- merge: read with FINAL.
{{
    config(
        materialized="materialized_view",
        schema=env_var("ASPECTS_EVENT_SINK_DATABASE", "event_sink"),
        engine=get_engine("ReplacingMergeTree(time_last_dumped)"),
        order_by="(course_key, tag_id, actor_id, criterion_id)",
        post_hook="OPTIMIZE TABLE {{ this }} {{ on_cluster() }} FINAL",
    )
}}
select
    id,
    actor_id,
    criterion_id,
    tag_id,
    taxonomy_id,
    object_id,
    course_key,
    status_id,
    status_name,
    parseDateTime64BestEffort(created, 6) as created,
    parseDateTime64BestEffort(modified, 6) as modified,
    parseDateTime64BestEffort(time_last_dumped, 6) as time_last_dumped
from {{ source("event_sink", "student_competency_criterion_status") }}
