CREATE TABLE IF NOT EXISTS dwd_ad_info_report_hb(
     `ad_source_channel`                    STRING
    ,`os`                                   STRING
    ,`ad_type`                              STRING
    ,`hb_flow_access_mode`                  STRING
    ,`app_id`                               STRING
    ,`placement_id`                         STRING
    ,`hb_app_callback_result`               STRING
    ,`app_error_code`                       STRING

    ,`ssp_app_id`                           STRING
    ,`ssp_placement_id`                     STRING
    ,`api_placement_id`                     STRING
    ,`time_stamp`                           STRING
    ,`server_time`                          STRING
    ,`ts` TIMESTAMP(3) METADATA FROM 'timestamp'
    ,WATERMARK FOR `ts` AS `ts` - INTERVAL '10' SECOND
) WITH(
    'connector' = 'kafka',
    'topic' = 'real-time-data-34-v2',
    'properties.bootstrap.servers' = '$KAFKA_SOURCE_BOOTSTRAP_SERVER',
    'properties.group.id' = 'realtime_dwd_report_34',
    'scan.topic-partition-discovery.interval' = '10000',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'latest',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false', /* 字段丢失任务不失败 */
    'json.ignore-parse-errors' = 'true'  /* 解析失败跳过 */
)