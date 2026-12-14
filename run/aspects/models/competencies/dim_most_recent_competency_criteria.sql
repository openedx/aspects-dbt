
      
  
    
    
    
        


        
  

  insert into `xapi`.`dim_most_recent_competency_criteria`
        ("id", "uuid", "leaf_group_id", "tag_id", "taxonomy_id", "object_id", "course_key", "rule_source", "rule_profile_id", "rule_type", "rule_payload", "graded_rule_op", "graded_rule_value", "archived", "time_last_dumped")-- One row per openedx-core competency criterion: one subsection (object_id)
-- assessed for one competency (tag_id), with its effective mastery rule as of the
-- last dump. A rule profile change re-dumps every criterion that uses it.
-- graded_rule_op / graded_rule_value are parsed from rule_payload for the Grade
-- rule type, the only one openedx-core has today; other types get '' and 0, so
-- filter on rule_type = 'Grade' before using them.
-- Rows include criteria no longer in use. archived is set only when the criterion
-- itself is archived, not its criteria group. Deletes are not sent: openedx-core
-- only deletes a criterion that no learner has a status on, so its row has no
-- learner statuses.
-- ReplacingMergeTree(time_last_dumped) keeps the latest dump per key only after a
-- merge: read with FINAL.

select
    id,
    uuid,
    leaf_group_id,
    tag_id,
    taxonomy_id,
    object_id,
    course_key,
    rule_source,
    rule_profile_id,
    rule_type,
    rule_payload,
    if(
        rule_type = 'Grade', JSONExtractString(rule_payload, 'op'), ''
    ) as graded_rule_op,
    if(
        rule_type = 'Grade', JSONExtractFloat(rule_payload, 'value'), 0
    ) as graded_rule_value,
    archived,
    parseDateTime64BestEffort(time_last_dumped, 6) as time_last_dumped
from `event_sink`.`competency_criterion`
  
    