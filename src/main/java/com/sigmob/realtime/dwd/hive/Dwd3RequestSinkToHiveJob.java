package com.sigmob.realtime.dwd.hive;

import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.ExecutionCheckpointingOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.SqlDialect;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.hive.HiveCatalog;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-09-02 11:42
 **/
@Slf4j
public class Dwd3RequestSinkToHiveJob {
    public static void main(String[] args) throws IOException {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Environment parameters must be specified  ex: local | test | formal");
            return;
        }
        // 读取kafka的SQL
        String DDL_DWD_REAL_TIME_KAFKA_REQUEST_SQL = params.get(REALTIME_KAFKA_DDL_PATH);
        // 创建Hive的SQL
        String DDL_DWD_REAL_TIME_HIVE_SQL = params.get(REALTIME_HIVE_DDL_PATH);
        // 插入Hive的SQL
        String DML_DWD_REAL_TIME_HIVE_SQL = params.get(REALTIME_HIVE_DML_PATH);
        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);
        String HIVE_CATALOG_DATABASE_NAME = params.get(CONFIG_ENV_PARAMS_CONSTANT).contains("dwd-test")
                ? TEST_HIVE_DATABASE_NAME
                : HIVE_DATABASE_NAME;

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        FlinkUtils.setCheckPoint(env, String.format(propertiesConfig.get(DWD_SINK_HIVE_CHECKPOINT_PATH), REQUEST_KEY));
        env.getConfig().setGlobalJobParameters(propertiesConfig);
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);


        // 执行 Kafka Dwd
        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
        Configuration tableConf = tableEnvironment.getConfig().getConfiguration();
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMinutes(5));
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_MODE, CheckpointingMode.AT_LEAST_ONCE);

        // 执行 Hive Catalog
        HiveCatalog hiveCatalog = new HiveCatalog(String.format(HIVE_CATALOG_NAME, REQUEST_KEY), HIVE_CATALOG_DATABASE_NAME, propertiesConfig.get(HIVE_CONF_DIR));
        tableEnvironment.registerCatalog(String.format(HIVE_CATALOG_NAME, REQUEST_KEY), hiveCatalog);
        tableEnvironment.useCatalog(String.format(HIVE_CATALOG_NAME, REQUEST_KEY));
        //   删除Kafka表（重启的时候 或者第一次启动的时候）
        tableEnvironment.executeSql(DDL_DROP_KAFKA_DWD_SQL.replace(KAFKA_TABLE_CONSTANT, String.format(propertiesConfig.get(DWD_KAFKA_TO_HIVE_TABLE), NUMBER_POINT_3 + "_request")));

        // 执行 kafka Source
        String dwdKafkaSql =
                FileUtils.readFileToString(new File(DDL_DWD_REAL_TIME_KAFKA_REQUEST_SQL))
                        .replace("$KAFKA_DWD_TOPIC", propertiesConfig.get(KAFKA_SINK_TOPIC_DWD_3_REQUEST))
                        .replace("$KAFKA_SOURCE_BOOTSTRAP_SERVER", propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER))
                        .replace("$KAFKA_DWD_GROUP_ID", String.format(propertiesConfig.get(KAFKA_SOURCE_DWS_GROUP_ID), NUMBER_POINT_3 + "_request"));
        tableEnvironment.executeSql(dwdKafkaSql).print();
        // 执行 Hive 表数据 写入 3 号点
        if (!Arrays.asList(tableEnvironment.listTables()).contains(String.format(propertiesConfig.get(DWD_REALTIME_HIVE_DB), NUMBER_POINT_3))) {
            String hiveDDLSQL = FileUtils.readFileToString(new File(DDL_DWD_REAL_TIME_HIVE_SQL));
            tableEnvironment.getConfig().setSqlDialect(SqlDialect.HIVE);
            tableEnvironment.executeSql(hiveDDLSQL).print();
        }
        // 执行 Hive Sink 写入 3 号点
        String hiveDMLSQL = FileUtils.readFileToString(new File(DML_DWD_REAL_TIME_HIVE_SQL));
        tableEnvironment.getConfig().setSqlDialect(SqlDialect.DEFAULT);
        tableEnvironment.executeSql(hiveDMLSQL);
    }
}
