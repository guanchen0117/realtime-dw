package com.sigmob.realtime.utils;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.HashMap;
import java.util.Map;

import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.conf.PropertiesConfig.C1_REDIS_AUTH;
import static com.sigmob.realtime.constant.CommonConstant.DEFAULT_POOL_NAME;

/**
 * @author: guanchen.yang
 * @date: 2022-06-08 15:28
 **/
@Slf4j
@Data
@NoArgsConstructor
public class JedisUtils {

    private static JedisPool jedisPool;

    private volatile static JedisUtils instance = null;

    private Map<String, JedisPool> pools = new HashMap<>();

    public static void init(ParameterTool params) {
        if (instance == null) {
            synchronized (JedisUtils.class) {
                if (instance == null) {
                    instance = new JedisUtils();
                    instance.createPool(params);
                }
            }
        }
    }

    public synchronized static Jedis getJedisResource(String poolName) throws Exception {
        if (instance == null) {
            throw new Exception("JedisPool is must be init....");
        }

        return instance.pools.get(poolName).getResource();
    }

    public void createPool(ParameterTool prop) {

        try {
            JedisPoolConfig config = new JedisPoolConfig();
            config.setMaxTotal(5000);
            config.setMaxIdle(10);
            config.setMaxWaitMillis(600 * 1000);
            config.setTestOnBorrow(false);
            config.setTestOnReturn(false);
            config.setTestWhileIdle(true);
            JedisPool jedisPool = new JedisPool(config, prop.get(C1_REDIS_HOST), Integer.parseInt(prop.get(C1_REDIS_PORT)), Integer.parseInt(prop.get(C1_REDIS_TIMEOUT)), prop.get(C1_REDIS_AUTH));
            pools.put(DEFAULT_POOL_NAME, jedisPool);
        } catch (NumberFormatException e) {
            SkyBookUtils.sendMessage(prop.get(C1_SKY_BOOK_ROBOT_TOKEN), "C1", DateUtilsPlus.getNowTime(), "Init redis fail." + e.getMessage());
            throw new RuntimeException("Init redis fail.", e);
        }
    }

    public static void close() {
        instance.pools.get(DEFAULT_POOL_NAME).close();
    }

}
