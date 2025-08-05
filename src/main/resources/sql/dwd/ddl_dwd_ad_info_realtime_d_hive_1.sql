CREATE TABLE realtime_dwd.dwd_ad_info_realtime_d0_1
(
    `unique_id`            string COMMENT 'Sigmob-uid',
    `idfa`                 string COMMENT '设备idfa',
    `google_aid`           string COMMENT 'google_aid',
    `imei`                 string COMMENT 'imei',
    `android_id`           string COMMENT 'android_id',
    `msa_oaid`             string COMMENT 'oaid',
    `idfv`                 string COMMENT 'idfv',
    `device_type`          string COMMENT '设备类型',
    `device_model`         string COMMENT '设备模型',
    `device_screen_pixel`  string COMMENT '设备屏幕像素',
    `device_screen_width`  string COMMENT '设备屏幕宽',
    `device_screen_height` string COMMENT '设备屏幕高',
    `device_name`          string COMMENT '设备名称',
    `device_brand`         string COMMENT '设备品牌',
    `device_language`      string COMMENT '设备语言',
    `device_id`            string COMMENT '设备Id',
    `app_id`               string COMMENT '变现应用ID',
    `udid`                 string COMMENT 'udid',
    `server_time`          string COMMENT 'server_time',
    `os`                   string COMMENT '操作系统'
)PARTITIONED BY(
        `ds` string COMMENT '数据日期-天'
) STORED AS parquet TBLPROPERTIES (
        'streaming-source.enable' = 'true',
        'streaming-source.partition.include' = 'latest',
        'streaming-source.monitor-interval' = '10 min',
        'sink.partition-commit.watermark-time-zone'='Asia/Shanghai',
        'streaming-source.partition-order' = 'partition-time',
        'partition.time-extractor.kind' = 'metastore,success-file',
        'partition.time-extractor.timestamp-pattern' = '$ds $hr:00:00',
        'sink.partition-commit.policy.kind' = 'metastore,success-file',
        'sink.rolling-policy.check-interval' = '5 min'
)