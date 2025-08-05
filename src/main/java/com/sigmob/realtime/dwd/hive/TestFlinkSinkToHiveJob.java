package com.sigmob.realtime.dwd.hive;

import com.sigmob.realtime.utils.FlinkUtils;
import com.sigmob.realtime.utils.PropertiesUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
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
import static com.sigmob.realtime.conf.DwdPropertiesConfig.DML_DWD_REAL_TIME_HIVE_SQL;
import static com.sigmob.realtime.conf.PropertiesConfig.KAFKA_SINK_BOOTSTRAP_SERVER;
import static com.sigmob.realtime.conf.PropertiesConfig.KAFKA_SOURCE_DWD_GROUP_ID;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.constant.CommonConstant.NUMBER_POINT_3;

/**
 * @author: guanchen.yang
 * @date: 2022-09-06 14:43
 **/
@Slf4j
public class TestFlinkSinkToHiveJob {
    public static void main(String[] args) throws IOException {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Environment parameters must be specified  ex: local | test | formal");
            return;
        }

        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);

        // 读取kafka的SQL
        String DDL_DWD_REAL_TIME_KAFKA_SQL = params.get(REALTIME_KAFKA_DDL_PATH);
        // 创建Hive的SQL
        String DDL_DWD_REAL_TIME_HIVE_SQL = params.get(REALTIME_HIVE_DDL_PATH);
        // 插入Hive的SQL
        String DML_DWD_REAL_TIME_HIVE_SQL = params.get(REALTIME_HIVE_DML_PATH);

        String SAVEPOINT_PATH = params.get("savepoint_path");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        FlinkUtils.setCheckPoint(env, "hdfs:///flink191/flink-checkpoints/test");
        env.getConfig().setGlobalJobParameters(propertiesConfig);

        // 执行 Kafka Dwd
        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
        Configuration tableConf = tableEnvironment.getConfig().getConfiguration();
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(10));
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_MODE, CheckpointingMode.EXACTLY_ONCE);
        if (!"0".equals(SAVEPOINT_PATH))
            tableConf.setString("execution.savepoint.path",SAVEPOINT_PATH);
        tableEnvironment.executeSql(DDL_DROP_KAFKA_DWD_SQL.replace(KAFKA_TABLE_CONSTANT, "kafka_table_tmp"));
        // 执行 Hive Catalog
        HiveCatalog hiveCatalog = new HiveCatalog("myHive", "realtime_dwd", "/data/deploy/realtime-dwd/");
        tableEnvironment.registerCatalog("myHive", hiveCatalog);
        tableEnvironment.useCatalog("myHive");

        // 执行 kafka Source
        String dwdKafkaSql =
                FileUtils.readFileToString(new File(DDL_DWD_REAL_TIME_KAFKA_SQL));
        tableEnvironment.getConfig().setSqlDialect(SqlDialect.DEFAULT);
        tableEnvironment.executeSql(dwdKafkaSql).print();


        if (!Arrays.asList(tableEnvironment.listTables()).contains("hive_table_tmp")) {
            // 执行 Hive 表数据
            String hiveDDLSQL = FileUtils.readFileToString(new File(DDL_DWD_REAL_TIME_HIVE_SQL));
            tableEnvironment.getConfig().setSqlDialect(SqlDialect.HIVE);
            tableEnvironment.executeSql(hiveDDLSQL).print();
        }
        // 执行 Hive Sink
        String hiveDMLSQL = FileUtils.readFileToString(new File(DML_DWD_REAL_TIME_HIVE_SQL));
        tableEnvironment.getConfig().setSqlDialect(SqlDialect.DEFAULT);
        tableEnvironment.executeSql(hiveDMLSQL);
    }
}
