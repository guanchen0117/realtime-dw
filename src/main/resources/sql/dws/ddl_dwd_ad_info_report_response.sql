CREATE TABLE IF NOT EXISTS dwd_ad_info_report_response(
     `ad_source_channel`                    STRING
    ,`os`                                   STRING
    ,`ad_type`                              STRING
    ,`bid_type`                             STRING
    ,`campain_id`                           STRING
    ,`creat_id`                             STRING
    ,`flow_access_mode`                     STRING
    ,`app_id`                               STRING
    ,`placement_id`                         STRING
    ,`api_placement_id`                     STRING
    ,`api_app_id`                           STRING
    ,`product_id`                           STRING
    ,`alg_ecpm_target`                      STRING
    ,`ad_info_template_id`                  STRING
    ,`alg_cold_start_state`                 STRING
    ,`alg_is_predict`                       STRING
    ,`alg_experiment_bucket_id_unfold`      STRING
    ,`alg_experiment_bucket_type_unfold`    STRING
    ,`alg_layer_id_unfold`                  STRING
    ,`alg_experiment_id_unfold`             STRING
    ,`alg_algorithm_id_unfold`              STRING
    ,`alg_calculate_ctr`                    STRING
    ,`alg_calculate_cvr`                    STRING
    ,`alg_predict_ctr`                      STRING
    ,`alg_predict_cvr`                      STRING

    ,`trans_ad_type`                        STRING
    ,`adver_app_id`                         STRING
    ,`ad_info_click_scene`                  STRING
    ,`ad_info_click_area`                   STRING
    ,`analysis_auto_click`                  STRING
    ,`ssp_app_id`                           STRING
    ,`ssp_placement_id`                     STRING
    ,`api_deal_id`                          STRING
    ,`error_info_channel_response_code`     STRING
    --     2023-07-18 新增
    ,`alg_adx_filter_ctime`                 STRING
    ,`alg_adx_flow_rate`                    STRING
    --     2023-07-11 新增
    ,`error_info_channel_reason`            STRING
    --     2023-03-27 新增
    ,`sdk_version`                          STRING
    ,`device_system_version`                STRING
    ,`analysis_ad_interact_type`            STRING
--     2023-04-03 新增
    ,`glob_product_id`                      STRING
    --     2023-04-14 新增
    ,`idfa`                                 STRING
    ,`income_bid_type`                      STRING
    ,`income_is_ocpm`                       STRING
    ,`income_price`                         STRING
    ,`income_compute_ecpm`                  STRING
    ,`income_ocpm_cpa_price`                STRING
    ,`dsp_conversion_target`                STRING
    ,`dsp_original_bid_price`               STRING

    ,`settlement_mode`                      STRING
    ,`settlement_s_price`                   STRING
    ,`settlement_bid_type_supply`           STRING

    ,`category`                             STRING

    ,`adx_ad_response`                      STRING

    ,`hb_app_callback_result`               STRING

    ,`request_time`                         STRING
    ,`time_stamp`                           STRING
    ,`server_time`                          STRING
    ,`ts` TIMESTAMP(3) METADATA FROM 'timestamp'
    ,WATERMARK FOR `ts` AS `ts` - INTERVAL '10' SECOND
) WITH(
    'connector' = 'kafka',
    'topic' = 'real-time-data-3-v2',
    'properties.bootstrap.servers' = '$KAFKA_SOURCE_BOOTSTRAP_SERVER',
    'properties.group.id' = 'realtime_dwd_report_3',
    'scan.topic-partition-discovery.interval' = '10000',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'latest',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false', /* 字段丢失任务不失败 */
    'json.ignore-parse-errors' = 'true'  /* 解析失败跳过 */
)