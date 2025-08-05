CREATE TABLE realtime_dwd.kafka_dwd_ad_info_realtime_d0_1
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
    `os`                   string COMMENT '操作系统',
    `ts`                   TIMESTAMP(3) METADATA FROM 'timestamp',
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