
      
  
    
    
    
        


        
  

  insert into `xapi`.`dim_learner_most_recent_competency_criterion_status`
        ("id", "actor_id", "criterion_id", "tag_id", "taxonomy_id", "object_id", "course_key", "status_id", "status_name", "created", "modified", "time_last_dumped")-- One row per learner x competency criterion with the learner's latest status on
-- it: Demonstrated (30) or AttemptedNotDemonstrated (10). openedx-core only raises
-- it, and judges the learner's current subsection grade against the criterion's
-- rule at grading time.
-- No row means the status is not available: openedx-core has not judged the learner
-- on the criterion, or the row has not reached ClickHouse yet (dump_data_to_clickhouse
-- --object student_competency_criterion_status).
-- The key is the row's identity in openedx-core: one status per learner and criterion.
-- tag_id, taxonomy_id, object_id and course_key are copied from the criterion when the
-- status is dumped. openedx-core does not stop a criterion from moving to another
-- group or object tag, so they can be stale: for a criterion's current course and
-- competency, join dim_most_recent_competency_criteria on criterion_id.
-- ReplacingMergeTree(time_last_dumped) keeps the latest dump per key only after a
-- merge: read with FINAL.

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
from `event_sink`.`student_competency_criterion_status`
  
    