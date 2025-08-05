export HADOOP_CLASSPATH=$(hadoop classpath)
number_point=${1}
parallelism=${2}

/data/deploy/flink-1.14.2/bin/flink run -d \
-p ${parallelism} \
-m yarn-cluster \
-ys 2 \
-yjm 4048 \
-ytm 4096 \
-ynm DWD-Realtime-${number_point}-Formal \
-yqu default \
-c com.sigmob.realtime.dwd.kafka.Dwd${number_point}OriginalLogEtlJob "/data/deploy/realtime-dwd/sigmob-realtime-0.1.1.jar" \
--config_path "/data/deploy/realtime-dwd/resources/dwd-formal.properties" \
--meta_dql_path '/data/deploy/realtime-dwd/resources/mysql-sql/dql_dwd_meta_data.sql'