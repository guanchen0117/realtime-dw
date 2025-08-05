package com.sigmob.realtime.dws;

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
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.io.File;
import java.time.Duration;

import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.CONFIG_ENV_PARAMS_CONSTANT;

/**
 * @author: guanchen.yang
 * @date: 2022-04-18 14:33
 **/
@Slf4j
public class DwsC1RealTimeJob {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Environment parameters must be specified  ex: local | test | formal");
            return;
        }

        ParameterTool  propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);


        String SQL_DIR = propertiesConfig.get(C1_REAL_TIME_SQL_DIR);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        FlinkUtils.setCheckPoint(env, C1_DWS_HDFS_CHECKPOINT_PATH);
        env.getConfig().setGlobalJobParameters(propertiesConfig);

//        env.setParallelism(1);

        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
        Configuration tableConf = tableEnvironment.getConfig().getConfiguration();
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(10));
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_MODE, CheckpointingMode.EXACTLY_ONCE);
        // 删除表再创建表
        tableEnvironment.executeSql("DROP TABLE IF EXISTS dwd_algorithm_info");
        // create dwd table
        String dwdSql = FileUtils.readFileToString(new File(SQL_DIR + propertiesConfig.get(C1_DWD_SQL)))
                .replace("$KAFKA_DWD_TOPIC", propertiesConfig.get(KAFKA_SINK_TOPIC_C1_DWD))
                .replace("$KAFKA_SOURCE_BOOTSTRAP_SERVER", propertiesConfig.get(KAFKA_SINK_BOOTSTRAP_SERVER))
                .replace("$KAFKA_DWD_GROUP_ID", propertiesConfig.get(KAFKA_SOURCE_DWD_GROUP_ID));
        tableEnvironment.executeSql(dwdSql).print();
        System.out.println(dwdSql);

        tableEnvironment.executeSql("DROP TABLE IF EXISTS dws_algorithm_info");
        // create dws table
        String dwsSql = FileUtils.readFileToString(new File(SQL_DIR + propertiesConfig.get(C1_DWS_SQL)))
                .replace("$KAFKA_DWS_TOPIC", propertiesConfig.get(KAFKA_SINK_TOPIC_C1_DWS))
                .replace("$KAFKA_SOURCE_BOOTSTRAP_SERVER", propertiesConfig.get(KAFKA_SINK_BOOTSTRAP_SERVER))
                .replace("$KAFKA_DWS_GROUP_ID", propertiesConfig.get(KAFKA_SOURCE_DWS_GROUP_ID));
        System.out.println(dwsSql);
        tableEnvironment.executeSql(dwsSql);

        // insert dws table
        String insertSql = FileUtils.readFileToString(new File(SQL_DIR + propertiesConfig.get(C1_INSERT_DWS_SQL)));
        System.out.println(insertSql);
        tableEnvironment.executeSql(insertSql);


    }

}
