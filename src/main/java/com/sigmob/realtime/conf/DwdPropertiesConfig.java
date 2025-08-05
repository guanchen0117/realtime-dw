package com.sigmob.realtime.conf;

/**
 * @author: guanchen.yang
 * @date: 2022-08-17 19:44
 **/
public class DwdPropertiesConfig {

    // Mysql
    public static final String MYSQL_DWD_META_DATA_HOST = "mysql.dwd.meta.host";
    public static final String MYSQL_DWD_META_DATA_USER = "mysql.dwd.meta.user";
    public static final String MYSQL_DWD_META_DATA_PASSWORD = "mysql.dwd.meta.password";
    public static final String MYSQL_DWD_META_DATA_DRIVER = "mysql.dwd.meta.driver";

    // Sigmob Web 平台
    public static final String MYSQL_SIGMOB_HOST = "mysql.sigmob.host";
    public static final String MYSQL_SIGMOB_USER = "mysql.sigmob.user";
    public static final String MYSQL_SIGMOB_PASSWORD = "mysql.sigmob.password";
    public static final String MYSQL_SIGMOB_DRIVER = "mysql.sigmob.driver";


    // Redis
    public static final String REDIS_HOST = "redis.host";

    public static final String REDIS_PORT = "redis.port";

    public static final String REDIS_TIMEOUT = "redis.timeout";

    public static final String REDIS_AUTH = "redis.auth";

    // Sigmob Redis
    public static final String SIGMOB_REDIS_HOST = "sigmob.redis.host";

    public static final String SIGMOB_REDIS_PORT = "sigmob.redis.port";

    public static final String SIGMOB_REDIS_TIMEOUT = "sigmob.redis.timeout";

    public static final String SIGMOB_REDIS_AUTH = "sigmob.redis.auth";

    // Distinct Redis
    public static final String DISTINCT_REDIS_HOST = "distinct.redis.host";

    public static final String DISTINCT_REDIS_PORT = "distinct.redis.port";

    public static final String DISTINCT_REDIS_TIMEOUT = "distinct.redis.timeout";

    public static final String DISTINCT_REDIS_AUTH = "distinct.redis.auth";
    // Hive
    public static final String HIVE_DWD_DRIVER_NAME = "hive.dwd.jdbc.driver";
    public static final String HIVE_DWD_URL = "hive.dwd.jdbc.url";

    // 飞书消息推送
    public static final String DWD_SKY_BOOK_ROBOT_TOKEN = "dwd.sky-book.robot.token";

    // redis修改列信息
    public static final String DWD_NUMBER_POINT_COLUMN_REDIS_KEY = "dwd.table.column.redis.key";

    public static final String DWD_NUMBER_POINT_ALTER_COLUMN_REDIS_KEY = "dwd.table.alter.column.redis.key";
    public static final String DWD_NUMBER_POINT_ALTER_COLUMN_REDIS_KEY_EXPIRE_TIME = "dwd.table.alter.column.redis.key.expire.time";

    // t+0表
    public static final String DWD_T0_TABLE_NAME = "dwd.t0.table.name";

    // t+1表
    public static final String DWD_T1_TABLE_NAME = "dwd.table.name";


    // 日志打宽存储信息
    public static final String DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY = "dwd.widen.log.redis.response.key";

    public static final String DWD_WIDEN_LOG_START_8_10003_REDIS_KEY = "dwd.widen.log.redis.start.key";

    public static final String DWD_WIDEN_LOG_34_REDIS_KEY = "dwd.widen.log.redis.34.key";

    public static final String DWD_CLICK_DISTINCT_5_REDIS_KEY = "dwd.click.distinct.5.redis.key";

    public static final String DWD_WIDEN_LOG_HB_35_10002_REDIS_KEY = "dwd.widen.log.redis.hb.key";

    public static final String DWD_WIDEN_LOG_DEVICE_1_10005_REDIS_KEY = "dwd.widen.log.redis.device.key";

    public static final String DWD_EVENT_DISTINCT_8_REDIS_KEY = "dwd.event.distinct.8.redis.key";

    public static final String DWD_WIDEN_LOG_REDIS_KEY = "dwd.widen.log.redis.key";

    public static final String DWD_WIDEN_REDIS_EXPIRE_TIME_1_10005 = "dwd.widen.log.redis.expire.time.1-10005";

    public static final String DWD_WIDEN_REDIS_EXPIRE_TIME_35_10002 = "dwd.widen.log.redis.expire.time.35-10002";

    public static final String DWD_WIDEN_REDIS_RETRY_TIME_35_10002 = "dwd.widen.log.hb.key.retry.time";

    public static final String DWD_WIDEN_REDIS_RESPONSE_RETRY_TIME = "dwd.widen.log.response.key.retry.time";

    public static final String DWD_WIDEN_RESPONSE_EXPIRE_TIME = "dwd.widen.log.redis.response.expire.time";

    public static final String DWD_WIDEN_START_EXPIRE_TIME = "dwd.widen.log.redis.start.expire.time";

    public static final String DWD_WIDEN_SIGMOB_START_EXPIRE_TIME = "dwd.widen.log.redis.start.sigmob.cpa.expire.time";


    public static final String DQL_DWD_META_DATA = "mysql.dql.dwd.meta.data.sql";


    // Flink CheckPoint
    public static final String DWD_HDFS_CHECKPOINT_PATH_1 = "dwd.hdfs.checkPoint.path.1";

    public static final String DWD_HDFS_CHECKPOINT_PATH_10 = "dwd.hdfs.checkPoint.path.10";


    public static final String DWD_HDFS_CHECKPOINT_PATH_3 = "dwd.hdfs.checkPoint.path.3";

    public static final String DWD_HDFS_CHECKPOINT_PATH_5 = "dwd.hdfs.checkPoint.path.5";

    public static final String DWD_HDFS_CHECKPOINT_PATH_8 = "dwd.hdfs.checkPoint.path.8";

    public static final String DWD_HDFS_CHECKPOINT_PATH_34 = "dwd.hdfs.checkPoint.path.34";

    public static final String DWD_HDFS_CHECKPOINT_PATH_35 = "dwd.hdfs.checkPoint.path.35";

    public static final String DWD_SINK_HIVE_CHECKPOINT_PATH = "dwd.sink.hive.checkPoint.path";

    public static final String DWS_EVENT_DISTINCT_CHECKPOINT_PATH_8 = "dws.event.distinct.checkpoint.path.8";

    public static final String DWS_REPORT_CHECKPOINT_PATH = "dws.report.checkPoint.path";

    public static final String DWD_35_10002_REDIS_KEY = "dwd.redis.key.35.10002";
    public static final String DWD_35_10002_REDIS_KEY_EXPIRE_TIME = "dwd.redis.key.expire.time.35.10002";

    public static final String DWD_5_CATEGORY_WHITE_LIST = "dwd.category.white.list.5";

    // Kafka bootstrap
    public static final String DWD_KAFKA_SINK_BOOTSTRAP_SERVER = "dwd.kafka.sink.bootstrap.servers";

    public static final String DWD_KAFKA_SOURCE_BOOTSTRAP_SERVER = "dwd.kafka.source.bootstrap.servers";

    // Kafka Source
    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_3 = "dwd.kafka.source.topic.data3";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_5 = "dwd.kafka.source.topic.data5";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_106 = "dwd.kafka.source.topic.data106";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_8 = "dwd.kafka.source.topic.data8";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_1 = "dwd.kafka.source.topic.data1";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_10 = "dwd.kafka.source.topic.data10";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_13 = "dwd.kafka.source.topic.data13";


    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_34 = "dwd.kafka.source.topic.data34";

    public static final String KAFKA_SOURCE_DWD_TOPIC_DWD_35 = "dwd.kafka.source.topic.data35";

    // Test Kafka Source
    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_3 = "test.dwd.kafka.source.topic.data3";

    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_5 = "test.dwd.kafka.source.topic.data5";

    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_8 = "test.dwd.kafka.source.topic.data8";

    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_1 = "test.dwd.kafka.source.topic.data1";

    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_34 = "test.dwd.kafka.source.topic.data34";

    public static final String TEST_KAFKA_SOURCE_DWD_TOPIC_DWD_35 = "test.dwd.kafka.source.topic.data35";

    // Test Flow Control
    public static final String TEST_FLOW_DATA_CONTROL = "test.flow.data.control";

    // kafka Source group id
    public static final String KAFKA_SOURCE_DWD_GROUP_ID = "source.dwd.realtime.group.id";

    public static final String KAFKA_SOURCE_DWD_EVENT_DISTINCT_GROUP_ID = "source.dwd.event.distinct.group.id";

    public static final String KAFKA_SOURCE_DWD_DPBACK_DISTINCT_GROUP_ID = "source.dwd.dpback.distinct.group.id";

    public static final String KAFKA_SOURCE_DWS_GROUP_ID = "source.dws.realtime.group.id";


    // Kafka Retry Topic
    public static final String KAFKA_SINK_TOPIC_DWD_DATA_RETRY_3 = "dwd.kafka.sink.topic.dwd.retry.3";
    public static final String KAFKA_SINK_TOPIC_DWD_DATA_RETRY_8 = "dwd.kafka.sink.topic.dwd.retry.8";
    public static final String KAFKA_SINK_TOPIC_DWD_DATA_RETRY_34 = "dwd.kafka.sink.topic.dwd.retry.34";

    // Hive Catalog
//    public static final String HIVE_CATALOG_NAME_KEY = "sig_hive_catalog_%s";

    public static final String DWD_KAFKA_TO_HIVE_TABLE = "dwd.kafka.to.hive.table";

    public static final String DWD_REALTIME_HIVE_DB = "dwd.hive.table";

    public static final String DDL_DROP_KAFKA_DWD_SQL = "DROP TABLE IF EXISTS $KAFKA_TABLE";

    public static final String HIVE_CONF_DIR = "dwd.hive-site.xml.path";

    // Kafka Sink
    public static final String KAFKA_SINK_TOPIC_DWD_3 = "dwd.kafka.sink.topic.data3";

    public static final String KAFKA_SINK_TOPIC_DWD_1 = "dwd.kafka.sink.topic.data1";

    public static final String KAFKA_SINK_TOPIC_DWD_10 = "dwd.kafka.sink.topic.data10";

    public static final String KAFKA_SINK_TOPIC_QIHANG_DPBACK = "dwd.kafka.sink.topic.qihang.dpback";



    public static final String KAFKA_SINK_TOPIC_DWD_3_REQUEST = "dwd.kafka.sink.topic.data3.request";

    public static final String KAFKA_SINK_TOPIC_DWD_5 = "dwd.kafka.sink.topic.data5";

    public static final String KAFKA_SINK_TOPIC_CLICK_DATA_5 = "dwd.kafka.sink.topic.click.data5";

    public static final String KAFKA_SINK_TOPIC_DWD_106 = "dwd.kafka.sink.topic.data106";


    public static final String KAFKA_SINK_TOPIC_DWD_8 = "dwd.kafka.sink.topic.data8";

    public static final String KAFKA_SINK_TOPIC_DWD_EVENT_DISTINCT_8 = "dwd.kafka.sink.topic.event.distinct.data8";

    public static final String KAFKA_SINK_TOPIC_DWD_34 = "dwd.kafka.sink.topic.data34";

    public static final String KAFKA_SINK_TOPIC_DWD_13 = "dwd.kafka.sink.topic.data13";

    public static final String KAFKA_SINK_TOPIC_DWD_35 = "dwd.kafka.sink.topic.data35";

    public static final String KAFKA_SINK_UID_TOPIC_DWD_35 = "dwd.kafka.sink.uid.topic.data35";


    // 作业开关
    public static final String OPERATION_CONTROL_SWITCH = "job.operation.control.switch";

    public static final String OPERATION_CONTROL_ELSE_SWITCH = "job.operation.control.else.switch";

    public static final String OPERATION_CONTROL_34_SWITCH = "job.operation.control.34.switch";

    // Flink SQL Path
    public static final String DDL_DWD_REAL_TIME_DIR = "ddl.dwd.realtime.dir";

    public static final String DDL_DWD_REAL_TIME_KAFKA_SQL = "ddl.dwd.realtime.kafka.sql";

    public static final String DDL_DWD_REAL_TIME_KAFKA_REQUEST_SQL = "ddl.dwd.realtime.kafka.request.sql";

    public static final String DDL_DWD_REAL_TIME_HIVE_SQL = "ddl.dwd.realtime.hive.sql";

    public static final String DML_DWD_REAL_TIME_HIVE_SQL = "dml.dwd.realtime.hive.sql";


}
