INSERT INTO dws_algorithm_info
SELECT
     ds
    ,FROM_UNIXTIME(req_timestamp/1000,'yyyy-MM-dd')                      AS request_ds
    ,FROM_UNIXTIME(req_timestamp/1000,'HH')                              AS request_hour
    ,FROM_UNIXTIME((time_stamp - 8 * 60 * 60 * 1000)/1000,'yyyy-MM-dd HH:mm')    AS record_time
    ,FROM_UNIXTIME(time_stamp/1000, 'yyyy-MM-dd HH:mm')                  AS t8_record_time
    ,IF(app_id IS NULL , '-', app_id)                                    AS app_id
    ,IF(platform IS NULL , '-', platform)                                AS platform
    ,IF(ad_type IS NULL , '-', ad_type)                                  AS ad_type
    ,IF(ad_source_channel IS NULL , '-', ad_source_channel)              AS ad_source_channel
    ,IF(creat_id IS NULL , '-', creat_id)                                AS creat_id
    ,IF(camp_id IS NULL , '-', camp_id)                                  AS camp_id
    ,IF(placement_id IS NULL , '-', placement_id)                        AS placement_id
    ,IF(ecpm_target IS NULL , '-', ecpm_target)                          AS ecpm_target
    ,IF(layer_id IS NULL , '-', layer_id)                                AS layer_id
    ,IF(is_predict IS NULL , '-', is_predict)                            AS is_predict
    ,IF(experiment_id IS NULL , '-', experiment_id)                      AS experiment_id
    ,IF(algorithm_id IS NULL , '-', algorithm_id)                        AS algorithm_id
    ,IF(algorithm_version IS NULL , '-', algorithm_version)              AS algorithm_version
    ,IF(cold_start_state IS NULL , '-', cold_start_state)                AS cold_start_state
    ,IF(experiment_bucket_id IS NULL , '-', experiment_bucket_id)        AS experiment_bucket_id
    ,IF(experiment_bucket_type IS NULL , '-', experiment_bucket_type)    AS experiment_bucket_type
    ,CAST(SUM(CASE WHEN bid_type='3' AND income_is_ocpm = '0' AND category = 'active' AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='3' AND income_is_ocpm = '1' AND category = 'start' AND income_compute_ecpm <> '-' THEN (CAST(income_compute_ecpm AS bigint)/1.0/100)/1.0/1000
          WHEN bid_type='2' AND income_is_ocpm = '0' AND category IN ('click','companion_click','full_video_click','demo_game_click') AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='2' AND income_is_ocpm = '1' AND category = 'start' AND income_compute_ecpm <> '-' THEN (CAST(income_compute_ecpm AS bigint)/1.0/100)/1.0/1000
          WHEN bid_type='1' AND category = 'start' AND price <> '-' THEN (CAST(price AS bigint)/1.0/100)/1.0/1000 else 0 end) AS DOUBLE)  AS demand_cost
    ,SUM(CASE WHEN category in ('response','request_not_response') THEN 1 ELSE 0 END)     AS req_num
    ,SUM(CASE WHEN category='response' AND source = '3' THEN 1 ELSE 0 END)                AS req_success_num
    ,SUM(CASE WHEN category='start' THEN  1 ELSE 0 END)                                   AS imp_num
    ,SUM(CASE WHEN category='show_skip' AND ad_type='4' THEN 1
                         WHEN category='ad_close' AND ad_type='2' THEN 1
                         WHEN category='finish' AND ad_type='1' THEN 1
                         WHEN category='ad_show' AND ad_type='5' THEN 1 ELSE 0 END)       AS finish_num
    ,SUM(CASE WHEN category='complete' AND ad_type IN ('1','4') THEN 1
              WHEN category='ad_close' AND ad_type='2' THEN 1
              WHEN category='ad_hide' AND ad_type='5' THEN 1 ELSE 0 END)                  AS completeview_num
    ,SUM(CASE WHEN category='click'  THEN 1 ELSE 0 END)                                   AS click_num
    ,SUM(CASE WHEN category IN ('click','companion_click','full_video_click','demo_game_click') THEN 1 ELSE 0 END)         AS all_click_num
    ,SUM(CASE WHEN category = 'active' THEN 1 ELSE 0 END)                                                                  AS active_num
    ,SUM(CASE WHEN category = 'dpback' THEN 1 ELSE 0 END)                                                                  AS dpback_num
    ,SUM(CASE WHEN category = 'start' THEN (
                  CASE WHEN bid_type = '1' AND price <> '-' THEN CAST(price AS bigint)/1.0/100/1000
                       WHEN bid_type = '2' AND price <> '-' AND compute_ctr <> '-' THEN CAST(price AS bigint)/1.0/100*CAST(compute_ctr AS double)
                       WHEN bid_type = '3' AND income_is_ocpm = '0' AND price <> '-' AND compute_cvr <> '-' THEN CAST(price AS bigint)/1.0/100*CAST(compute_cvr AS double)
                       WHEN bid_type = '3' AND income_is_ocpm = '1' AND income_ocpm_cpa_price <> '-' AND  compute_cvr <> '-' THEN CAST(income_ocpm_cpa_price AS bigint)/1.0/100*CAST(compute_cvr AS double)
                  ELSE 0 END) ELSE 0 END)                                                                                 AS sum_dsp_ecpm
    ,SUM(CASE WHEN category = 'start' THEN (
                  CASE WHEN bid_type = '1' AND price <> '-' THEN CAST(price AS bigint)/1.0/100/1000
                       WHEN bid_type = '2' AND price <> '-' AND predict_ctr <> '-' THEN CAST(price AS bigint)/1.0/100*CAST(predict_ctr AS double)
                       WHEN bid_type = '3' AND income_is_ocpm = '0' AND price <> '-' AND predict_cvr <> '-' THEN CAST(price AS bigint)/1.0/100*CAST(predict_cvr AS double)
                       WHEN bid_type = '3' AND income_is_ocpm = '1' AND income_ocpm_cpa_price <> '-' AND predict_cvr <> '-' THEN CAST(income_ocpm_cpa_price AS bigint)/1.0/100*CAST(predict_cvr AS double)
                  ELSE 0 END) ELSE 0 END)                                                                                 AS sum_predict_dsp_ecpm
    ,SUM(CASE WHEN bid_type IS NOT NULL AND category = 'start' THEN 1 ELSE 0 END)                                         AS count_dsp_ecpm
    ,IF(income_is_ocpm IS NULL, '0',income_is_ocpm)         AS income_is_ocpm
    ,CAST(SUM(CASE WHEN bid_type='3' AND income_is_ocpm = '0' AND category = 'active' AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='3' AND income_is_ocpm = '1' AND category = 'active' AND income_ocpm_cpa_price <> '-' THEN CAST(income_ocpm_cpa_price AS bigint)/1.0/100
          WHEN bid_type='2' AND dsp_conversion_target NOT IN ('122') AND category IN ('click','companion_click','full_video_click','demo_game_click') AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='2' AND income_is_ocpm = '1' AND dsp_conversion_target IN ('122') AND category = 'dpback' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='1' AND category = 'start' AND price <> '-' THEN (CAST(price AS bigint)/1.0/100)/1.0/1000 else 0 end) AS DOUBLE)   AS traditional_demand_cost
    ,CAST(SUM(CASE WHEN bid_type='3' AND category = 'active' AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='2' AND dsp_conversion_target NOT IN ('122') AND category IN ('click','companion_click','full_video_click','demo_game_click') AND price <> '-' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='2' AND income_is_ocpm = '1' AND dsp_conversion_target IN ('122') AND category = 'dpback' THEN CAST(price AS bigint)/1.0/100
          WHEN bid_type='1' AND category = 'start' AND price <> '-' THEN (CAST(price AS bigint)/1.0/100)/1.0/1000 else 0 end) AS DOUBLE)   AS expect_demand_cost
    ,SUM(CASE WHEN category = 'start' THEN CAST(compute_ctr AS double) ELSE 0 END)     AS sum_compute_ctr
    ,SUM(CASE WHEN category = 'start' THEN CAST(compute_cvr AS double) ELSE 0 END)     AS sum_compute_cvr
    ,dsp_conversion_target
    ,window_start
    ,window_end
  FROM
     TABLE(TUMBLE(TABLE dwd_algorithm_info, DESCRIPTOR(ts), INTERVAL '30' SECOND ))
  GROUP BY
       ds
      ,FROM_UNIXTIME(req_timestamp/1000,'yyyy-MM-dd')
      ,FROM_UNIXTIME(req_timestamp/1000,'HH')
      ,FROM_UNIXTIME((time_stamp - 8 * 60 * 60 * 1000)/1000, 'yyyy-MM-dd HH:mm')
      ,FROM_UNIXTIME(time_stamp/1000,'yyyy-MM-dd HH:mm')
      ,app_id
      ,platform
      ,ad_type
      ,ad_source_channel
      ,creat_id
      ,camp_id
      ,placement_id
      ,ecpm_target
      ,layer_id
      ,is_predict
      ,experiment_id
      ,algorithm_id
      ,algorithm_version
      ,cold_start_state
      ,experiment_bucket_id
      ,experiment_bucket_type
      ,income_is_ocpm
      ,dsp_conversion_target
      ,window_start
      ,window_end