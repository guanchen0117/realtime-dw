INSERT INTO TABLE hive_table
SELECT
      user_id
     ,order_amount
     ,DATE_FORMAT(ts, 'yyyy-MM-dd')
     ,DATE_FORMAT(ts, 'HH')
FROM kafka_table;