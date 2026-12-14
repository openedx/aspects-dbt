
    
    

with all_values as (

    select
        graded_rule_op as value_field,
        count(*) as n_records

    from `xapi`.`dim_most_recent_competency_criteria`
    group by graded_rule_op

)

select *
from all_values
where value_field not in (
    'gte','lte','eq',''
)


