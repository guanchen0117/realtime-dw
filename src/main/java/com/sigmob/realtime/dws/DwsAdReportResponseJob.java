package com.sigmob.realtime.dws;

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
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.io.File;
import java.io.IOException;
import java.time.Duration;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.DWD_KAFKA_SINK_BOOTSTRAP_SERVER;
import static com.sigmob.realtime.conf.DwdPropertiesConfig.DWS_REPORT_CHECKPOINT_PATH;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2023-03-20 11:22
 **/
@Slf4j
public class DwsAdReportResponseJob {
    public static void main(String[] args) throws IOException {
        final ParameterTool params = ParameterTool.fromArgs(args);
        if (!params.has(CONFIG_ENV_PARAMS_CONSTANT)) {
            log.error("Config path parameters must be specified");
            return;
        }

        ParameterTool propertiesConfig = PropertiesUtil.getPropertiesConfig(params, CONFIG_ENV_PARAMS_CONSTANT);

        // kafka Dwd Source
        String DDL_DWD_REPORT_RESPONSE_SQL = params.get(REALTIME_DWD_REPORT_DDL_RESPONSE_PATH);
        // kafka Dws Sink
        String DDL_DWS_REPORT_RESPONSE_SQL = params.get(REALTIME_DWS_REPORT_RESPONSE_DDL_PATH);
        // Insert into dws topic
        String DML_DWS_REPORT_RESPONSE_SQL = params.get(REALTIME_DWS_REPORT_DML_RESPONSE_PATH);
        // Start
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        FlinkUtils.setCheckPoint(env, String.format(propertiesConfig.get(DWS_REPORT_CHECKPOINT_PATH), DWS_RESPONSE_KEY));
        env.getConfig().setGlobalJobParameters(propertiesConfig);
        env.getCheckpointConfig().enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        // 执行 Kafka Dwd
        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode()
                .build();

        StreamTableEnvironment tableEnvironment = StreamTableEnvironment.create(env, settings);
        Configuration tableConf = tableEnvironment.getConfig().getConfiguration();
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(10));
        tableConf.set(ExecutionCheckpointingOptions.CHECKPOINTING_MODE, CheckpointingMode.AT_LEAST_ONCE);


        // create dwd report response table
        tableEnvironment.executeSql("DROP TABLE IF EXISTS dwd_ad_info_report_response");
        String dwdReportResponseDDL = FileUtils.readFileToString(new File(DDL_DWD_REPORT_RESPONSE_SQL))
                .replace("$KAFKA_SOURCE_BOOTSTRAP_SERVER", propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER));
        tableEnvironment.executeSql(dwdReportResponseDDL).print();

        tableEnvironment.executeSql("DROP TABLE IF EXISTS dws_ad_info_report_response");
        // create dws table
        String dwsReportDDL = FileUtils.readFileToString(new File(DDL_DWS_REPORT_RESPONSE_SQL))
                .replace("$KAFKA_SOURCE_BOOTSTRAP_SERVER", propertiesConfig.get(DWD_KAFKA_SINK_BOOTSTRAP_SERVER));
        tableEnvironment.executeSql(dwsReportDDL).print();

        // insert dws table
        String dwsReportResponseDML = FileUtils.readFileToString(new File(DML_DWS_REPORT_RESPONSE_SQL));
        tableEnvironment.executeSql(dwsReportResponseDML).print();
    }
}
