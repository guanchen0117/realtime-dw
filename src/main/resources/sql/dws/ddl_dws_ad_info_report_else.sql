CREATE TABLE IF NOT EXISTS dws_ad_info_reort_else(
-- ******** 维度 *********
-- +++ 基础维度 +++
     `ds`                               STRING
    ,`request_ds`                       STRING
    ,`request_hour`                     STRING
    ,`record_time`                      STRING
    ,`t8_record_time`                   STRING
    ,`app_id`                           STRING
    ,`placement_id`                     STRING
    ,`ad_source_channel`                STRING
    ,`os`                               STRING
    ,`ad_type`                          STRING
    ,`income_bid_type`                  STRING
    ,`settlement_mode`                  STRING
    ,`campain_id`                       STRING
    ,`creat_id`                         STRING
    ,`product_id`                       STRING
    ,`flow_access_mode`                 STRING

-- +++ 媒体维度 +++
    ,`api_placement_id`                 STRING
    ,`api_app_id`                       STRING
    ,`ssp_app_id`                       STRING
    ,`ssp_placement_id`                 STRING
    ,`api_deal_id`                      STRING

-- +++ 算法维度 +++
    ,`alg_ecpm_target`                  STRING
    ,`ad_info_template_id`              STRING
    ,`alg_cold_start_state`             STRING
    ,`alg_is_predict`                   STRING
    ,`alg_experiment_bucket_id`         STRING
    ,`alg_experiment_bucket_type`       STRING
    ,`alg_layer_id`                     STRING
    ,`alg_experiment_id`                STRING
    ,`alg_algorithm_id`                 STRING

-- +++ 其他维度 +++
    ,`trans_ad_type`                    STRING
    ,`adver_app_id`                     STRING
    ,`ad_info_click_scene`              STRING
    ,`ad_info_click_area`               STRING
    ,`analysis_auto_click`              STRING
    ,`error_info_channel_response_code` STRING
    --     2023-03-27 新增
    ,`sdk_version`                      STRING
    ,`device_system_version`            STRING
    ,`analysis_ad_interact_type`        STRING
    --     2023-04-03 新增
    ,`glob_product_id`                  STRING
    ,`app_error_code`                   STRING
    ,`idfa_legal`                       STRING
--        2023-07-04 新增
    ,`alg_overfitting_flow_type`            STRING
    --     2023-07-18 新增
    ,`alg_adx_filter_ctime`                 STRING
    ,`alg_adx_flow_rate`                    STRING
-- ******** Demand收入 ********
    ,`demand_cost`                      DOUBLE
    ,`demand_cost_cent`                 DOUBLE
    ,`traditional_demand_cost`          DOUBLE
    ,`expect_demand_cost`               DOUBLE
    ,`dsp_original_demand_cost`         DOUBLE
    -- ******** Supply收入 ********
    ,`supply_revenue`                   DOUBLE
    ,`supply_revenue_cent`              DOUBLE
    -- ******** 行为 ********
    ,`request_num`                      BIGINT
    ,`response_num`                     BIGINT
    ,`ad_response_num`                  BIGINT
    ,`imp_num`                          BIGINT
    ,`open_deeplink_num`                BIGINT
    ,`all_click_num`                    BIGINT
    ,`finish_num`                       BIGINT
    ,`active_num`                       BIGINT
    ,`dpback_num`                       BIGINT
    ,`pageview_num`                     BIGINT
    ,`download_start_num`               BIGINT
    ,`download_finish_num`              BIGINT
    ,`install_start_num`                BIGINT
    ,`install_finish_num`               BIGINT
    ,`app_back_num`                     BIGINT
    ,`completeview_num`                 BIGINT
    -- ******** 算法 ********
    ,`sum_compute_ctr`                  DOUBLE -- 预估CTR
    ,`sum_compute_cvr`                  DOUBLE -- 预估CVR
    ,`sum_dsp_ecpm`                     DOUBLE -- 预估收入
    ,`sum_predict_dsp_ecpm`             DOUBLE -- 预估eCPM(拟合前)
    ,`dsp_for_adx_ecpm`                 DOUBLE
    ,`t_start`                          TIMESTAMP(3)
    ,`t_end`                            TIMESTAMP(3)
) WITH(
    'connector' = 'kafka',
    'topic' = 'real-time-dws-report',
    'properties.bootstrap.servers' = '$KAFKA_SOURCE_BOOTSTRAP_SERVER',
    'format' = 'json'
)
