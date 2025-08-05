package com.sigmob.realtime.conf;


/**
 * @author: guanchen.yang
 * @date: 2022-04-12 19:31
 **/
public class PropertiesConfig {

    public static final String KAFKA_SOURCE_BOOTSTRAP_SERVER = "kafka.source.bootstrap.servers";
    public static final String KAFKA_SOURCE_TOPIC_DATA_3 = "kafka.source.topic.data3";
    public static final String KAFKA_SOURCE_TOPIC_DATA_8 = "kafka.source.topic.data8";

    public static final String KAFKA_REALTIME_DWD_GROUP_ID = "c1.dwd.realtime.group.id";
    public static final String KAFKA_REALTIME_DWD_RETRY_GROUP_ID = "c1.dwd.realtime.retry.group.id";
    public static final String KAFKA_SOURCE_DWD_GROUP_ID = "c1.source.dwd.realtime.group.id";
    public static final String KAFKA_SOURCE_DWS_GROUP_ID = "c1.source.dws.realtime.group.id";

    public static final String KAFKA_SINK_BOOTSTRAP_SERVER = "kafka.sink.bootstrap.servers";
    public static final String KAFKA_SINK_TOPIC_C1_DWD = "kafka.sink.topic.c1.dwd";
    public static final String KAFKA_SINK_TOPIC_C1_DWS = "kafka.sink.topic.c1.dws";
    public static final String KAFKA_SINK_TOPIC_C1_DWD_RETRY = "kafka.sink.topic.c1.dwd.retry";

    public static final String C1_DWD_HDFS_CHECKPOINT_PATH = "c1.dwd.hdfs.checkPoint.path";
    public static final String C1_DWS_HDFS_CHECKPOINT_PATH = "c1.dws.hdfs.checkPoint.path";

    public static final String C1_REAL_TIME_SQL_DIR = "ddl.c1.realtime.dir";
    public static final String C1_DWD_SQL = "ddl.dwd.c1.realtime";
    public static final String C1_DWS_SQL = "ddl.dws.c1.realtime";
    public static final String C1_INSERT_DWS_SQL = "dml.dws.insert.c1.realtime";

    public static final String C1_REDIS_HOST = "c1.redis.host";
    public static final String C1_REDIS_PORT = "c1.redis.port";
    public static final String C1_REDIS_AUTH = "c1.redis.auth";
    public static final String C1_REDIS_TIMEOUT = "c1.redis.timeout";

    public static final String C1_REDIS_RESPONSE_EXPIRE_TIME = "c1.redis.key.response.expire.time";
    public static final String C1_REDIS_CLICK_EXPIRE_TIME = "c1.redis.key.click.expire.time";
    public static final String C1_REDIS_START_EXPIRE_TIME = "c1.redis.key.start.expire.time";

    public static final String C1_UNUSUAL_RETRY_DATA_TIMEOUT = "c1.unusual.retry.data.timeout";
    public static final String C1_DISTINCT_EVENT_DATA_EXPIRE_TIME = "c1.distinct.event.data.expire.time";

    public static final String C1_SKY_BOOK_ROBOT_TOKEN = "c1.sky-book.robot.token";


//    public PropertiesConfig(String env) {
//        PropertiesUtil.init(env);
//
//        this.KAFKA_SOURCE_BOOTSTRAP_SERVER = PropertiesUtil.getStrProperty(KAFKA_SOURCE_BOOTSTRAP_SERVER);
//        this.KAFKA_SOURCE_TOPIC_DATA_3 = PropertiesUtil.getStrProperty(KAFKA_SOURCE_TOPIC_DATA_3);
//        this.KAFKA_SOURCE_TOPIC_DATA_8 = PropertiesUtil.getStrProperty(KAFKA_SOURCE_TOPIC_DATA_8);
//
//        this.KAFKA_REALTIME_DWD_GROUP_ID = PropertiesUtil.getStrProperty(KAFKA_REALTIME_DWD_GROUP_ID);
//        this.KAFKA_SOURCE_DWD_GROUP_ID = PropertiesUtil.getStrProperty(KAFKA_SOURCE_DWD_GROUP_ID);
//        this.KAFKA_SOURCE_DWS_GROUP_ID = PropertiesUtil.getStrProperty(KAFKA_SOURCE_DWS_GROUP_ID);
//
//        this.KAFKA_SINK_BOOTSTRAP_SERVER = PropertiesUtil.getStrProperty(KAFKA_SINK_BOOTSTRAP_SERVER);
//        this.KAFKA_SINK_TOPIC_C1_DWD = PropertiesUtil.getStrProperty(KAFKA_SINK_TOPIC_C1_DWD);
//        this.KAFKA_SINK_TOPIC_C1_DWS = PropertiesUtil.getStrProperty(KAFKA_SINK_TOPIC_C1_DWS);
//
//        this.C1_DWD_HDFS_CHECKPOINT_PATH = PropertiesUtil.getStrProperty(C1_DWD_HDFS_CHECKPOINT_PATH);
//        this.C1_DWS_HDFS_CHECKPOINT_PATH = PropertiesUtil.getStrProperty(C1_DWS_HDFS_CHECKPOINT_PATH);
//
//        this.C1_DWD_SQL = PropertiesUtil.getStrProperty(C1_DWD_SQL);
//        this.C1_DWS_SQL = PropertiesUtil.getStrProperty(C1_DWS_SQL);
//        this.C1_INSERT_DWS_SQL = PropertiesUtil.getStrProperty(C1_INSERT_DWS_SQL);
//        this.C1_REAL_TIME_SQL_DIR = PropertiesUtil.getStrProperty(C1_REAL_TIME_SQL_DIR);
//
//    }

}
