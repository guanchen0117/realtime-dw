package com.sigmob.realtime.func.dws;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.DwdElseDistinctJedisUtils;
import com.sigmob.realtime.utils.DwdJedisUtils;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.support.ConnectionPoolSupport;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.hadoop.yarn.webapp.hamlet.Hamlet;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;

/**
 * @author: guanchen.yang
 * @date: 2023-03-17 16:36
 **/
@Slf4j
public class ProcessDwdEventDistinctFunc extends KeyedProcessFunction<String, String, JSONObject> {


    private ParameterTool params;

    private transient RedisClient redisClient;
    //    private transient StatefulRedisConnection<String, String> connection;
    private transient RedisAsyncCommands<String, String> async;

    private transient GenericObjectPool<StatefulRedisConnection<String, String>> pool;


    public ProcessDwdEventDistinctFunc(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        RedisURI redis = RedisURI.builder()
                .withHost(params.get(DISTINCT_REDIS_HOST))
                .withPort(Integer.parseInt(params.get(DISTINCT_REDIS_PORT)))
                .withPassword(params.get(DISTINCT_REDIS_AUTH))
                .withTimeout(Duration.of(1, ChronoUnit.SECONDS))
                .build();
        redisClient = RedisClient.create(redis);

        GenericObjectPoolConfig<StatefulRedisConnection<String, String>> poolConfig =
                new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(800);
        poolConfig.setMaxIdle(200);
        poolConfig.setTestOnBorrow(false);
        poolConfig.setTestOnReturn(false);
        poolConfig.setTestWhileIdle(true);

        pool = ConnectionPoolSupport.createGenericObjectPool(() -> redisClient.connect(), poolConfig);
    }


    /**
     * 获取8号点在redis的去重key
     *
     * @param dwdSource8
     * @return
     */
    public String getDistinctEventKey(JSONObject dwdSource8, String redisKey) {
        String category = dwdSource8.getString(CATEGORY_KEY);
        String vid = ANALYSIS_CLOSE_CARD_VALUE.equals(dwdSource8.getString(ANALYSIS_CLOSE_CARD_KEY))
                ? dwdSource8.getString(REQUEST_ID_KEY) :
                dwdSource8.getString(VID_KEY);
        return String.format(redisKey, category, vid);
    }

    @Override
    public void processElement(String value, KeyedProcessFunction<String, String, JSONObject>.Context ctx, Collector<JSONObject> out) throws Exception {
        StatefulRedisConnection<String, String> connection = null;
        try {
            JSONObject dwdSource8 = JSONObject.parseObject(value);
            String eventDistinctKey = getDistinctEventKey(dwdSource8, params.get(DWD_EVENT_DISTINCT_8_REDIS_KEY));
            String category = dwdSource8.getString(CATEGORY_KEY);
            List<String> distinctEventBlackList = Arrays.asList("open_deeplink_failed",
                    "skip", "play_quarter", "play_two_quarters", "play_three_quarters", "show",
                    "video_start");
            if (!distinctEventBlackList.contains(category)) {
                connection = pool.borrowObject();
                RedisCommands<String, String> sync = connection.sync();
                if ("active".equals(category)) {
                    if (sync.exists(eventDistinctKey) == 0){
                        sync.set(eventDistinctKey, "1");
                        out.collect(dwdSource8);
                    }
                } else if (sync.exists(eventDistinctKey) == 0) {
                    sync.setex(eventDistinctKey, 24 * 60 * 60, "1");
                    out.collect(dwdSource8);
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (connection != null) pool.returnObject(connection);
        }
    }
}
