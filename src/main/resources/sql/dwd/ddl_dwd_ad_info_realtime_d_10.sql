CREATE TABLE realtime_dwd.kafka_dwd_ad_info_realtime_d0_10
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
    `time_zone`       string COMMENT '时区',
    `app_version`     string COMMENT 'app版本号',
    `ts`              TIMESTAMP(3) METADATA FROM 'timestamp',
    WATERMARK FOR `ts` AS `ts` - INTERVAL '10' SECOND
) WITH (
      'connector' = 'kafka',
      'topic' = '$KAFKA_DWD_TOPIC',
      'properties.bootstrap.servers' = '$KAFKA_SOURCE_BOOTSTRAP_SERVER',
      'properties.group.id' = '$KAFKA_DWD_GROUP_ID',
      'scan.startup.mode' = 'group-offsets',
      'properties.auto.offset.reset' = 'latest',
      'scan.topic-partition-discovery.interval' = '10000',
      'format' = 'json',
      'json.fail-on-missing-field' = 'false', /* 字段丢失任务不失败 */
      'json.ignore-parse-errors' = 'true' /* 解析失败跳过 */
      )