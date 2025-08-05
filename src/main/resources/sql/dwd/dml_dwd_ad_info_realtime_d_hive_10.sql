INSERT INTO realtime_dwd.dwd_ad_info_realtime_d0_10
SELECT `app_id`
     , `gid`
     , `vid`
     , `unique_id`
     , `update_time`
     , `time_stamp`
     , `placement_id`
     , `os`
     , `package_name`
     , `package_name_cn`
     , `wmsession_id`
     , `network_type`
     , `google_aid`
     , `imei`
     , `android_id`
     , `oaid`
     , `udid`
     , `sdk_version`
     , `server_time`
     , `time_zone`
     , `app_version`
     , substr(server_time, 1, 10)
FROM realtime_dwd.kafka_dwd_ad_info_realtime_d0_10