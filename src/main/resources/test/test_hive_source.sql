SET table.sql-dialect=hive;
CREATE TABLE hive_table_oss (
  user_id STRING,
  order_amount DOUBLE
) PARTITIONED BY (dt STRING, hr STRING) STORED AS parquet
 LOCATION
'oss://sig-osshdfs-test.cn-beijing.oss-dls.aliyuncs.com/tmp/hive_table_oss'
TBLPROPERTIES (
-- 当日用 snappy 离线表用gzip
  'streaming-source.enable' = 'true',
  'streaming-source.partition.include' = 'latest',
  'streaming-source.monitor-interval' = '1 min',
  'sink.partition-commit.watermark-time-zone'='Asia/Shanghai',
  'streaming-source.partition-order' = 'partition-time',
  'partition.time-extractor.kind' = 'metastore,success-file',
  'partition.time-extractor.timestamp-pattern' = '$ds $hr:00:00',
  'sink.partition-commit.policy.kind' = 'metastore,success-file'
)
