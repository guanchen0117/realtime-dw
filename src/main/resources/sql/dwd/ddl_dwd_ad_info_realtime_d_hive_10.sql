CREATE TABLE realtime_dwd.dwd_ad_info_realtime_d0_10
(
    `app_id`          string COMMENT '变现媒体应用ID',
    `gid`             string COMMENT '媒体用户ID',
    `vid`             string COMMENT '广告请求ID',
    `unique_id`       string COMMENT 'unique_id',
    `update_time`     string COMMENT '包的最新安装时间',
    `time_stamp`      string COMMENT '时间戳',
    `placement_id`    string COMMENT '广告位ID',
    `os`              string COMMENT '操作系统',
    `package_name`    string COMMENT '包名',
    `package_name_cn` string COMMENT '中文包名',
    `wmsession_id`    string COMMENT '聚合的会话ID',
    `network_type`    string COMMENT '网络类型',
    `google_aid`      string COMMENT 'google_aid',
    `imei`            string COMMENT 'imei',
    `android_id`      string COMMENT 'android_id',
    `oaid`            string COMMENT 'oaid',
    `udid`            string COMMENT 'udid',
    `sdk_version`     string COMMENT 'SDK版本号',
    `server_time`     string COMMENT '服务器时间',
    `time_zone`       string COMMENT '时区'
) PARTITIONED BY(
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