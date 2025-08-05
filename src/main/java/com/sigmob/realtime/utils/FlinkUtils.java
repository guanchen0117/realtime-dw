package com.sigmob.realtime.utils;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.concurrent.TimeUnit;

/**
 * @author: guanchen.yang
 * @date: 2022-04-18 14:05
 **/
public class FlinkUtils {

    /**
     * 获取Flink客户端
     *
     * @return
     */
    public static void setCheckPoint(StreamExecutionEnvironment env, String checkPointPath) {

        // new version flink
        env.setStateBackend(new HashMapStateBackend());
        // storage path
        env.getCheckpointConfig().setCheckpointStorage(new FileSystemCheckpointStorage(checkPointPath));
        env.enableCheckpointing(3 * 60 * 1000L, CheckpointingMode.AT_LEAST_ONCE);
        // checkpoint mode
//        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        // other strategy
        // 设置两次ckp中间停顿的时间
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(60 * 1000L);
        // ckp的超时时间
        env.getCheckpointConfig().setCheckpointTimeout(10 * 60 * 1000L);
        // ckp最多的数量 最多只有一次, 假如间隔5min 但是一次执行的时候消耗6min导致数据会出问题
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(100);
//        Flink 1.14.2 版本不支持这个配置
//        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.failureRateRestart(5, Time.of(3, TimeUnit.MINUTES), Time.of(5, TimeUnit.SECONDS)));

    }

}
