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

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.DWD_RETRY_8_POOL_NAME;
import static com.sigmob.realtime.constant.CommonConstant.DWD_RETRY_POOL_NAME;

/**
 * @author: guanchen.yang
 * @date: 2022-06-08 15:28
 **/
@Slf4j
@Data
@NoArgsConstructor
public class DwdRetry8JedisUtils {

    private static JedisPool jedisPool;

    private volatile static DwdRetry8JedisUtils instance = null;

    private Map<String, JedisPool> pools = new HashMap<>();

    public static void init(ParameterTool params) {
        if (instance == null) {
            synchronized (DwdRetry8JedisUtils.class) {
                if (instance == null) {
                    instance = new DwdRetry8JedisUtils();
                    instance.createPool(params);
                }
            }
        }
    }

    public synchronized static Jedis getJedisClient(String poolName) throws Exception {
        if (instance == null) {
            throw new Exception("JedisPool is must be init....");
        }

        return instance.pools.get(poolName).getResource();
    }

    public void createPool(ParameterTool prop) {

        try {
            JedisPoolConfig config = new JedisPoolConfig();
            config.setMaxTotal(3000);
            config.setMaxIdle(200);
            config.setMaxWaitMillis(600 * 1000);
            config.setTestOnBorrow(false);
            config.setTestOnReturn(false);
            config.setTestWhileIdle(true);
            JedisPool jedisRetryPool = new JedisPool(config, prop.get(REDIS_HOST), Integer.parseInt(prop.get(REDIS_PORT)), Integer.parseInt(prop.get(REDIS_TIMEOUT)), prop.get(REDIS_AUTH));

            pools.put(DWD_RETRY_8_POOL_NAME, jedisRetryPool);
//            pools.put(DWD_RETRY_3_POOL_NAME, jedisRetry3Pool);
//            pools.put(DWD_UNUSUAL_3_POOL_NAME, jedisUnusual3Pool);
//            pools.put(DWD_RETRY_8_POOL_NAME, jedisRetry8Pool);
//            pools.put(DWD_UNUSUAL_8_POOL_NAME, jedisUnusual8Pool);


        } catch (NumberFormatException e) {
            SkyBookUtils.sendMessage(prop.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "Init redis fail." + e.getMessage());
            throw new RuntimeException("DWD Init redis fail.", e);
        }
    }

    public static void close() {
    }

}
