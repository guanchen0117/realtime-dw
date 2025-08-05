package com.sigmob.realtime.test;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.impl.StreamFormatAdapter;
import org.apache.flink.connector.file.src.reader.TextLineFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;

/**
 * @author: guanchen.yang
 * @date: 2024-11-29 16:08
 **/
public class DmpYMTest {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamFormatAdapter<String> textFormat = new StreamFormatAdapter<>(new TextLineFormat());
        FileSource.FileSourceBuilder<String> stringFileSourceBuilder = FileSource.forBulkFileFormat(textFormat, new Path("oss://ai-warehouse.cn-beijing.oss-dls.aliyuncs.com/ai.db/feature_key_bucket_alitag"));

        FileSource<String> featureKeyInfo = stringFileSourceBuilder
                .monitorContinuously(Duration.ofDays(1L))
                .build();
        DataStreamSource<String> dataStreamSource = env.fromSource(featureKeyInfo, WatermarkStrategy.noWatermarks(), "feature-File-Source");
        dataStreamSource.broadcast();

        env.execute();
    }
}
