-- 计算返回
INSERT INTO dws_ad_info_reort_response
SELECT
     substr(server_time,1,10)                                                                 AS ds
    ,substr(request_time,1,10)                                                                AS request_ds
    ,substr(request_time,12,2)                                                                AS request_hour
    ,FROM_UNIXTIME((CAST(time_stamp AS BIGINT) - 8 * 60 * 60 * 1000)/1000,'yyyy-MM-dd HH:mm')                 AS record_time
    ,FROM_UNIXTIME(CAST(time_stamp AS BIGINT)/1000, 'yyyy-MM-dd HH:mm')                                       AS t8_record_time
    ,IF(app_id IS NULL, '-', app_id)                                                          AS app_id
    ,IF(placement_id IS NULL, '-', placement_id)                                              AS placement_id
    ,IF(ad_source_channel IS NULL, '-', ad_source_channel)                                    AS ad_source_channel
    ,IF(os IS NULL, '-', os)                                                                  AS os
    ,IF(ad_type IS NULL, '-', ad_type)                                                        AS ad_type
    ,IF(income_bid_type IS NULL, '-', income_bid_type)                                        AS income_bid_type
    ,IF(settlement_mode IS NULL, '-', settlement_mode)                                        AS settlement_mode
    ,IF(ad_source_channel = '1000', campain_id, '-')                                          AS campain_id
    ,IF(ad_source_channel = '1000', creat_id, '-')                                            AS creat_id
    ,IF(product_id IS NULL, '-',  product_id)                                                 AS product_id
    ,IF(flow_access_mode  IS NULL, '-',  flow_access_mode)                                    AS flow_access_mode
    ,IF(api_placement_id  IS NULL, '-', api_placement_id)                                     AS api_placement_id
    ,IF(api_app_id IS NULL, '-', api_app_id)                                                  AS api_app_id
    ,IF(ssp_app_id IS NULL, '-', ssp_app_id)                                                  AS ssp_app_id
    ,IF(ssp_placement_id IS NULL, '-', ssp_placement_id)                                      AS ssp_placement_id
    ,IF(api_deal_id IS NULL, '-',  api_deal_id)                                               AS api_deal_id
    ,IF(alg_ecpm_target IS NULL, '-', alg_ecpm_target)                                        AS alg_ecpm_target
    ,IF(ad_info_template_id IS NULL, '-', ad_info_template_id)                                AS ad_info_template_id
    ,IF(alg_cold_start_state IS NULL, '-', alg_cold_start_state)                              AS alg_cold_start_state
    ,IF(alg_is_predict IS NULL, '-', alg_is_predict)                                          AS alg_is_predict
    ,'-'                                                                                      AS alg_experiment_bucket_id
    ,IF(alg_experiment_bucket_type_unfold IS NULL, '-', alg_experiment_bucket_type_unfold)    AS alg_experiment_bucket_type
    ,IF(alg_layer_id_unfold IS NULL, '-', alg_layer_id_unfold)                                AS alg_layer_id
    ,IF(alg_experiment_id_unfold IS NULL, '-', alg_experiment_id_unfold)                      AS alg_experiment_id
    ,IF(alg_algorithm_id_unfold  IS NULL, '-', alg_algorithm_id_unfold)                       AS alg_algorithm_id
    ,IF(trans_ad_type IS NULL, '-', trans_ad_type)                                            AS trans_ad_type
    ,IF(adver_app_id IS NULL OR ad_source_channel = '1000', '-', adver_app_id)                AS adver_app_id
    ,'-'                                                                                      AS ad_info_click_scene
    ,'-'                                                                                      AS ad_info_click_area
    ,IF(analysis_auto_click IS NULL, '-',  analysis_auto_click)                               AS analysis_auto_click
    ,IF(error_info_channel_reason IS NULL,  error_info_channel_response_code, error_info_channel_reason)      AS error_info_channel_response_code
    ,IF(sdk_version IS NULL, '-', sdk_version)                                                AS sdk_version
    ,IF(device_system_version IS NULL, '-', device_system_version)                            AS device_system_version
    ,IF(analysis_ad_interact_type IS NULL, '-', analysis_ad_interact_type)                    AS analysis_ad_interact_type
    ,IF(glob_product_id IS NULL, '-', glob_product_id)                                        AS glob_product_id
    ,'-'                                                                                      AS app_error_code
    ,IF(idfa IS NOT NULL AND idfa <> '00000000-0000-0000-0000-000000000000', '1', '0')        AS idfa_legal
    ,IF(alg_adx_filter_ctime IS NULL, '否', '是')                                              AS alg_adx_filter_ctime
    ,IF(alg_adx_flow_rate IS NULL, '-', alg_adx_flow_rate)                                                 AS alg_adx_flow_rate
    -- ******** Demand收入 ********
    ,0                                                AS demand_cost
    ,0                                                AS traditional_demand_cost
    ,0                                                AS expect_demand_cost
    ,0                                                AS dsp_original_demand_cost
        -- ******** Supply收入 ********
    ,0                                                AS supply_revenue
        -- ******** 行为 ********
    ,SUM(1)                                           AS request_num
    ,SUM(1)                                           AS response_num
    ,SUM(IF(adx_ad_response = '1', 1, 0))             AS ad_response_num
    ,0                                                AS imp_num
    ,0                                                AS open_deeplink_num
    ,0                                                AS all_click_num
    ,0                                                AS finish_num
    ,0                                                AS active_num
    ,0                                                AS dpback_num
    ,0                                                AS pageview_num
    ,0                                                AS download_start_num
    ,0                                                AS download_finish_num
    ,0                                                AS install_start_num
    ,0                                                AS install_finish_num
    ,0                                                AS app_back_num
        -- ******** 算法 ********
    ,0                                                AS sum_compute_ctr
    ,0                                                AS sum_compute_cvr
    ,0                                                AS sum_dsp_ecpm
    ,0                                                AS sum_predict_dsp_ecpm
    ,SUM(CAST(alg_predict_cvr AS double)/CAST(alg_calculate_cvr AS double))  AS sum_matching_cvr_coefficient
    ,window_start
    ,window_end
FROM
    TABLE(TUMBLE(TABLE dwd_ad_info_report_response, DESCRIPTOR(ts), INTERVAL '30' SECOND ))
GROUP BY
     substr(server_time,1,10)
    ,substr(request_time,1,10)
    ,substr(request_time,12,2)
    ,FROM_UNIXTIME((CAST(time_stamp AS BIGINT) - 8 * 60 * 60 * 1000)/1000,'yyyy-MM-dd HH:mm')
    ,FROM_UNIXTIME(CAST(time_stamp AS BIGINT)/1000, 'yyyy-MM-dd HH:mm')
    ,app_id
    ,placement_id
    ,ad_source_channel
    ,os
    ,ad_type
    ,income_bid_type
    ,settlement_mode
    ,IF(ad_source_channel = '1000', campain_id, '-')
    ,IF(ad_source_channel = '1000', creat_id, '-')
    ,product_id
    ,flow_access_mode
    ,api_placement_id
    ,api_app_id
    ,ssp_app_id
    ,ssp_placement_id
    ,api_deal_id
    ,alg_ecpm_target
    ,ad_info_template_id
    ,alg_cold_start_state
    ,alg_is_predict
    ,'-'
    ,alg_experiment_bucket_type_unfold
    ,alg_layer_id_unfold
    ,alg_experiment_id_unfold
    ,alg_algorithm_id_unfold
    ,trans_ad_type
    ,IF(adver_app_id IS NULL OR ad_source_channel = '1000', '-', adver_app_id)
    ,analysis_auto_click
    ,IF(error_info_channel_reason IS NULL,  error_info_channel_response_code, error_info_channel_reason)
    ,IF(alg_adx_filter_ctime IS NULL, '否', '是')
    ,IF(alg_adx_flow_rate IS NULL, '-', alg_adx_flow_rate)
    ,sdk_version
    ,device_system_version
    ,analysis_ad_interact_type
    ,glob_product_id
    ,IF(idfa IS NOT NULL AND idfa <> '00000000-0000-0000-0000-000000000000', '1', '0')
    ,window_start
    ,window_end