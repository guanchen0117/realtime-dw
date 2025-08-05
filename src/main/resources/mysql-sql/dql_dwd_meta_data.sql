SELECT
     original_column
    ,number_point
    ,dimension_field
    ,dwd_column
    ,widen_code
    ,extend_code
    ,demand_person
    ,add_date
    ,update_date
    ,update_content
    ,column_meaning
    ,data_type
FROM
    bdweb_v2.dwd_meta_data
WHERE
    number_point = '$numberPoint'