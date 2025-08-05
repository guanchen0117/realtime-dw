SET table.sql-dialect=default;
DROP TABLE IF EXISTS kafka_table;
CREATE TABLE kafka_table (
  user_id STRING,
  order_amount DOUBLE,
  `ts` TIMESTAMP(3) METADATA FROM 'timestamp',
  WATERMARK FOR `ts` AS `ts` - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'test-flink-hive',
    'properties.bootstrap.servers' = '10.26.18.84:9092,10.26.18.85:9092,10.26.18.86:9092',
    'properties.group.id' = 'test-flink-hive-1',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false', /* 字段丢失任务不失败 */
    'json.ignore-parse-errors' = 'true'  /* 解析失败跳过 */
);