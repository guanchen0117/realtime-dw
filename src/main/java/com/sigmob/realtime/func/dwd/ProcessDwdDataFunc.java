package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.*;
import com.sigmob.realtime.utils.DwdJedisUtils;
import com.sigmob.realtime.utils.DwdSigmobJedisUtils;
import com.sigmob.realtime.utils.StringByteArrayCodec;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.support.ConnectionPoolSupport;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessETL1.process1DataLog;
import static com.sigmob.realtime.process.ProcessETL34.process34DataLog;
import static com.sigmob.realtime.process.ProcessETL35.process35DataLog;
import static com.sigmob.realtime.process.ProcessETL5.process5DataLog;
import static com.sigmob.realtime.process.ProcessETL8.process8DataLog;
import static jdk.nashorn.internal.runtime.regexp.joni.Config.log;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 21:37
 **/
public class ProcessDwdDataFunc extends KeyedProcessFunction<DwdDataUniqueKey, DwdDataConfigBean, DwdDataBean> {

    private Jedis jedis;

    private ParameterTool params;

    private OutputTag<DwdDataBean> unusualData;

    private transient RedisClient redisNewClient;

    private transient GenericObjectPool<StatefulRedisConnection<String, byte[]>> redisNewPool;


    //    private transient StatefulRedisConnection<String, String> connection;

    public ProcessDwdDataFunc(ParameterTool params, OutputTag<DwdDataBean> unusualData) {
        this.params = params;
        this.unusualData = unusualData;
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
        redisNewClient = RedisClient.create(redis);
        GenericObjectPoolConfig<StatefulRedisConnection<String, byte[]>> newPoolConfig =
                new GenericObjectPoolConfig<>();
        newPoolConfig.setMaxTotal(500);
        newPoolConfig.setMaxIdle(200);
        newPoolConfig.setTestOnBorrow(false);
        newPoolConfig.setTestOnReturn(false);
        newPoolConfig.setTestWhileIdle(true);
        StringByteArrayCodec codec = new StringByteArrayCodec();
        redisNewPool = ConnectionPoolSupport.createGenericObjectPool(() -> redisNewClient.connect(codec), newPoolConfig);
//        DwdJedisUtils.init(params);
//        DwdSigmobJedisUtils.init(params);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void processElement(DwdDataConfigBean value, Context ctx, Collector<DwdDataBean> out) throws Exception {
        // TODO 1、跟元数据交互 2、分点号，分事件对不同的数据做拆分
        Map<String, String> payload = value.getPayload();
        String source = payload.get(SOURCE_KEY);
        String category = payload.get(CATEGORY_KEY);
        StatefulRedisConnection<String, byte[]> connection = null;

        Map<String, List<DwdMetaData>> dwdMetaDataMap =
                null;
        try {
            dwdMetaDataMap = value.getMetaDataConfigBean().getMetaDataConfig();
            Jedis jedis = null;
            // 扩展列
            switch (source) {
                case NUMBER_POINT_1:
                    process1DataLog(payload, dwdMetaDataMap, jedis, params);
                    break;
                case NUMBER_POINT_34:
                    try {
                        connection = redisNewPool.borrowObject();
                        RedisAsyncCommands<String, byte[]> async = connection.async();
                        DwdDataBean dwdDataBean34 = process34DataLog(payload, dwdMetaDataMap, async, params);

                        if ("1".equals(params.get(OPERATION_CONTROL_34_SWITCH))) {
                            out.collect(dwdDataBean34);
                        } else {
                            if (dwdDataBean34.isWiden()) {
                                out.collect(dwdDataBean34);
                            } else {
                                ctx.output(unusualData, dwdDataBean34);
                            }
                        }
                    } catch (Exception e) {
                        System.out.println("jedis error: " + e.getMessage());
                    } finally {
                        if (connection != null) redisNewPool.returnObject(connection);
                    }
                    break;
                case NUMBER_POINT_35:
                    out.collect(process35DataLog(payload, dwdMetaDataMap, jedis, params));
                    break;
                case NUMBER_POINT_5:
                    out.collect(process5DataLog(payload, dwdMetaDataMap));
                    break;
                case NUMBER_POINT_8:
                    jedis = new Jedis(params.get(REDIS_HOST), Integer.parseInt(params.get(REDIS_PORT)), Integer.parseInt(params.get(REDIS_TIMEOUT)));
                    jedis.auth(params.get(REDIS_AUTH));
                    DwdDataBean dwdDataBean8 = process8DataLog(payload, dwdMetaDataMap, jedis, params);
//                    System.out.println("dwdDataBean8 -> " + dwdDataBean8);
                    if ("1".equals(params.get(OPERATION_CONTROL_ELSE_SWITCH))) {
                        out.collect(dwdDataBean8);
                    } else {
                        if (dwdDataBean8.isWiden()) {
                            out.collect(dwdDataBean8);
                        } else {
                            ctx.output(unusualData, dwdDataBean8);
                        }
                    }

                    break;
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

    }


}
