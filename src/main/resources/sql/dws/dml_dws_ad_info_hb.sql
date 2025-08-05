-- 计算媒体侧请求
INSERT INTO dws_ad_info_reort_hb
SELECT
     substr(server_time,1,10)                                                   AS ds
    ,'-'                                                                        AS request_ds
    ,'-'                                                                        AS request_hour
    ,FROM_UNIXTIME((CAST(time_stamp AS BIGINT) - 8 * 60 * 60 * 1000)/1000,'yyyy-MM-dd HH:mm')   AS record_time
    ,FROM_UNIXTIME(CAST(time_stamp AS BIGINT)/1000, 'yyyy-MM-dd HH:mm')                         AS t8_record_time
    ,IF(app_id IS NULL, '-', app_id)                                            AS app_id
    ,IF(placement_id IS NULL, '-', placement_id)                                AS placement_id
    ,IF(ad_source_channel IS NULL, '-', ad_source_channel)                      AS ad_source_channel
    ,IF(os IS NULL, '-', os)                                                    AS os
    ,IF(ad_type IS NULL, '-', ad_type)                                          AS ad_type
    ,'-'                                                                        AS income_bid_type
    ,'-'                                                                        AS settlement_mode
    ,'-'                                                                        AS campain_id
    ,'-'                                                                        AS creat_id
    ,'-'                                                                        AS product_id
    ,IF(hb_flow_access_mode  IS NULL, '-',  hb_flow_access_mode)                AS flow_access_mode
    ,IF(api_placement_id IS NULL, '-', api_placement_id)                        AS api_placement_id
    ,'-'                                                                        AS api_app_id
    ,IF(ssp_app_id IS NULL, '-', ssp_app_id)                                    AS ssp_app_id
    ,IF(ssp_placement_id IS NULL, '-', ssp_placement_id)                        AS ssp_placement_id
    ,'-'                                                                        AS api_deal_id
    ,'-'                                                                        AS alg_ecpm_target
    ,'-'                                                                        AS ad_info_template_id
    ,'-'                                                                        AS alg_cold_start_state
    ,'-'                                                                        AS alg_is_predict
    ,'-'                                                                        AS alg_experiment_bucket_id
    ,'-'                                                                        AS alg_experiment_bucket_type
    ,'-'                                                                        AS alg_layer_id
    ,'-'                                                                        AS alg_experiment_id
    ,'-'                                                                        AS alg_algorithm_id
    ,'-'                                                                        AS trans_ad_type
    ,'-'                                                                        AS adver_app_id
    ,'-'                                                                        AS ad_info_click_scene
    ,'-'                                                                        AS ad_info_click_area
    ,'-'                                                                        AS analysis_auto_click
    ,'-'                                                                        AS error_info_channel_response_code
    ,'-'                                                                        AS sdk_version
    ,'-'                                                                        AS device_system_version
    ,'-'                                                                        AS analysis_ad_interact_type
    ,'-'                                                                        AS glob_product_id
    ,IF(app_error_code IS NULL, '-', app_error_code)                            AS app_error_code
    ,'-'                                                                        AS idfa_legal
    -- ******** Demand收入 ********
    ,0         AS demand_cost
    ,0         AS traditional_demand_cost
    ,0         AS expect_demand_cost
    ,0         AS dsp_original_demand_cost
        -- ******** Supply收入 ********
    ,0         AS supply_revenue
        -- ******** 行为 ********
    ,0         AS request_num
    ,0         AS response_num
    ,0         AS ad_response_num
    ,0         AS imp_num
    ,0         AS open_deeplink_num
    ,0         AS all_click_num
    ,0         AS finish_num
    ,0         AS active_num
    ,0         AS dpback_num
    ,0         AS pageview_num
    ,0         AS download_start_num
    ,0         AS download_finish_num
    ,0         AS install_start_num
    ,0         AS install_finish_num
    ,SUM(IF(hb_app_callback_result = '1', 1, 0))         AS app_back_num
        -- ******** 算法 ********
    ,0         AS sum_compute_ctr
    ,0         AS sum_compute_cvr
    ,0         AS sum_dsp_ecpm
    ,0         AS sum_predict_dsp_ecpm
    ,0         AS dsp_for_adx_ecpm
    ,window_start
    ,window_end
FROM
    TABLE(TUMBLE(TABLE dwd_ad_info_report_hb, DESCRIPTOR(ts), INTERVAL '30' SECOND ))
GROUP BY
     substr(server_time,1,10)
    ,FROM_UNIXTIME((CAST(time_stamp AS BIGINT) - 8 * 60 * 60 * 1000)/1000,'yyyy-MM-dd HH:mm')
    ,FROM_UNIXTIME(CAST(time_stamp AS BIGINT)/1000, 'yyyy-MM-dd HH:mm')
    ,app_id
    ,placement_id
    ,ad_source_channel
    ,os
    ,ad_type
    ,hb_flow_access_mode
    ,ssp_app_id
    ,ssp_placement_id
    ,api_placement_id
    ,app_error_code
    ,window_start
    ,window_end