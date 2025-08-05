package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdUniqueId;
import com.sigmob.realtime.utils.DwdJedisUtils;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.support.ConnectionPoolSupport;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.conf.DwdPropertiesConfig.REDIS_AUTH;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2025-05-08 10:57
 **/
@Slf4j
public class ProcessRequestUidFunc extends KeyedProcessFunction<String, Map<String, String>, JSONObject> {

    private ParameterTool params;

    private transient RedisClient redisClient;
    //    private transient StatefulRedisConnection<String, String> connection;
    private transient RedisAsyncCommands<String, String> async;

    private transient GenericObjectPool<StatefulRedisConnection<String, String>> pool;


    public ProcessRequestUidFunc(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        RedisURI redis = RedisURI.builder()
                .withHost(params.get(REDIS_HOST))
                .withPort(Integer.parseInt(params.get(REDIS_PORT)))
                .withPassword(params.get(REDIS_AUTH))
                .withTimeout(Duration.of(1, ChronoUnit.SECONDS))
                .build();
        redisClient = RedisClient.create(redis);

        GenericObjectPoolConfig<StatefulRedisConnection<String, String>> poolConfig =
                new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(1200);
        poolConfig.setMaxIdle(800);
        poolConfig.setTestOnBorrow(false);
        poolConfig.setTestOnReturn(false);
        poolConfig.setTestWhileIdle(true);

        pool = ConnectionPoolSupport.createGenericObjectPool(() -> redisClient.connect(), poolConfig);
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (pool != null) {
            pool.close();
        }
    }

    @Override
    public void processElement(Map<String, String> payload, KeyedProcessFunction<String, Map<String, String>, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
//        Distinct uid 7 day

        StatefulRedisConnection<String, String> connection = null;

        try {
//            Map<String, String> payload = value.getPayload();
//            params.get(REDIS_HOST), Integer.parseInt(params.get(REDIS_PORT)), Integer.parseInt(params.get(REDIS_TIMEOUT))
            if (!ctx.getCurrentKey().equals("-") && payload.containsKey(UID_KEY) && "1".equals(String.valueOf(payload.getOrDefault(FLOW_ACCESS_MODE_KEY, "-")))) {
                connection = pool.borrowObject();
                RedisAsyncCommands<String, String> async = connection.async();
                String uid = payload.getOrDefault(UID_KEY, "-");
                if (!"-".equals(String.valueOf(uid))) {
                    if (async.exists(uid).get(30, TimeUnit.MILLISECONDS) == 0) {
                        async.setex(uid, 7 * 24 * 60 * 60, "1");
                        JSONObject resUidJSON = new JSONObject();
                        resUidJSON.put(OS_KEY, payload.getOrDefault(OS_KEY, "-"));
                        resUidJSON.put("imei", payload.getOrDefault("imei", "-"));
                        resUidJSON.put("oaid", payload.getOrDefault("oaid", "-"));
                        resUidJSON.put("idfa", payload.getOrDefault("idfa", "-"));
                        resUidJSON.put("caid", payload.getOrDefault("caid_v0", "-"));
                        resUidJSON.put("uid", uid);
                        out.collect(resUidJSON);
                    }
                }
            }
        } catch (Exception e) {
            log.error(String.format("Redis expection : %s, %s ", e.getMessage(), e));
        } finally {
            try {
                if (connection != null) {
                    pool.returnObject(connection);
                }
            } catch (Exception e) {
                log.error(String.format("Redis expection : %s, %s ", e.getMessage(), e));
            }
        }


    }
}


