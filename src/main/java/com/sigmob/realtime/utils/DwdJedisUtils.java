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
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2022-06-08 15:28
 **/
@Slf4j
@Data
@NoArgsConstructor
public class DwdJedisUtils {

    private static JedisPool jedisPool;

    private volatile static DwdJedisUtils instance = null;

    private Map<String, JedisPool> pools = new HashMap<>();

    public static void init(ParameterTool params) {
        if (instance == null) {
            synchronized (DwdJedisUtils.class) {
                if (instance == null) {
                    instance = new DwdJedisUtils();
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
            config.setMaxTotal(500);
            config.setMaxIdle(20);
            config.setMaxWaitMillis(900 * 1000);
            config.setTestOnBorrow(false);
            config.setTestOnReturn(false);
            config.setTestWhileIdle(true);
            JedisPool jedisPool = new JedisPool(config, prop.get(REDIS_HOST), Integer.parseInt(prop.get(REDIS_PORT)), Integer.parseInt(prop.get(REDIS_TIMEOUT)), prop.get(REDIS_AUTH));

            pools.put(DWD_REDIS_POOL_NAME, jedisPool);
        } catch (NumberFormatException e) {
            SkyBookUtils.sendMessage(prop.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "Init redis fail." + e.getMessage());
            throw new RuntimeException("DWD Init redis fail.", e);
        }
    }

    public static void close() {
        instance.pools.get(DWD_REDIS_POOL_NAME).close();
    }

}
