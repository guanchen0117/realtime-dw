package com.sigmob.realtime;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * @author: guanchen.yang
 * @date: 2023-09-27 14:49
 **/
public class TestFlink {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // new version flink
        env.setStateBackend(new HashMapStateBackend());
        // storage path
        env.getCheckpointConfig().setCheckpointStorage(new FileSystemCheckpointStorage("file:///Users/happy/Desktop/tmp"));
        env.enableCheckpointing(60 * 1000L, CheckpointingMode.AT_LEAST_ONCE);
        // checkpoint mode
//        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        // other strategy
        // 设置两次ckp中间停顿的时间
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(60 * 1000L);
        // ckp的超时时间
        env.getCheckpointConfig().setCheckpointTimeout(60 * 1000L);
        // ckp最多的数量 最多只有一次, 假如间隔5min 但是一次执行的时候消耗6min导致数据会出问题
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
//        Flink 1.14.2 版本不支持这个配置
//        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.failureRateRestart(5, org.apache.flink.api.common.time.Time.of(3, TimeUnit.MINUTES), org.apache.flink.api.common.time.Time.of(5, TimeUnit.SECONDS)));
        String s = "1 12 3 4";
        env.fromCollection(Arrays.asList(s.split(" ")))
                .flatMap((FlatMapFunction<String, Tuple2<String, Long>>) (line, collector) -> {
                    String[] words = line.split(" ");
                    for (String word : words) {
                        collector.collect(Tuple2.of(word, 1L));
                    }
                }).returns(Types.TUPLE(Types.STRING, Types.LONG)).keyBy(0).timeWindow(Time.seconds(4)).sum(1).print();

        env.execute("job1");
    }
}
