CREATE TABLE test_realtime_dwd.dwd_ad_info_realtime_d0_34(
    `vid` string COMMENT '广告请求ID',
    `request_id` string COMMENT '请求ID',
    `time_stamp` string COMMENT '时间戳',
    `server_time` string COMMENT '服务端时间',
    `request_ip` string COMMENT '请求IP',
    `app_id` string COMMENT '变现媒体应用ID',
    `ad_source_channel` string COMMENT '广告渠道ID',
    `placement_id` string COMMENT '广告位ID',
    `os` string COMMENT '操作系统',
    `ip` string COMMENT 'IP',
    `app_info_publisher_id` string COMMENT '开发者ID',
    `bid_cur_for_ssp` string COMMENT '对媒体出价的货币单位',
    `bid_loss_code` string COMMENT '出价失败编码',
    `hb_price_for_ssp_ori` string COMMENT '对媒体的出价（与货币单位一致）',
    `hb_price_for_ssp` string COMMENT '对媒体的出价（人民币）',
    `hb_id` string COMMENT 'HB_ID',
    `hb_flow_access_mode` string COMMENT '流量接入类型',
    `hb_type` string COMMENT 'hb类型',
    `hb_app_win_price` string COMMENT '媒体竞胜价格',
    `hb_app_callback_result` string COMMENT '媒体回调竞胜状态',
    `hb_win_platform_code` string COMMENT '竞价胜出方',
    `payload`  map<string, string> COMMENT '其他数据'
)PARTITIONED BY (
    `ds` string COMMENT '数据日期--天',
    `hr` string COMMENT '数据日期--小时')
STORED AS parquet TBLPROPERTIES (
  'streaming-source.enable' = 'true',
  'streaming-source.partition.include' = 'latest',
  'streaming-source.monitor-interval' = '5 min',
  'sink.partition-commit.watermark-time-zone'='Asia/Shanghai',
  'streaming-source.partition-order' = 'partition-time',
  'partition.time-extractor.kind' = 'metastore,success-file',
  'partition.time-extractor.timestamp-pattern' = '$ds $hr:00:00',
  'sink.partition-commit.policy.kind' = 'metastore,success-file',
  'sink.rolling-policy.check-interval' = '5 min'
)