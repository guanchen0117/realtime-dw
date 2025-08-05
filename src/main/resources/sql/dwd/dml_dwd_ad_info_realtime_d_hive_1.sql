INSERT INTO realtime_dwd.dwd_ad_info_realtime_d0_1
SELECT `unique_id`
     , `idfa`
     , `google_aid`
     , `imei`
     , `android_id`
     , `msa_oaid`
     , `idfv`
     , `device_type`
     , `device_model`
     , `device_screen_pixel`
     , `device_screen_width`
     , `device_screen_height`
     , `device_name`
     , `device_brand`
     , `device_language`
     , `device_id`
     , `app_id`
     , `udid`
     , `server_time`
     , `os`
     , substr(server_time, 1, 10)
FROM realtime_dwd.kafka_dwd_ad_info_realtime_d0_1