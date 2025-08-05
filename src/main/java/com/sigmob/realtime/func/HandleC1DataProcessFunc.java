package com.sigmob.realtime.func;

import com.alibaba.fastjson.JSON;
import com.sigmob.realtime.bean.C1DwdDataBean;
import com.sigmob.realtime.bean.C1DwdDataUniqueKey;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.JedisUtils;
import com.sigmob.realtime.utils.SkyBookUtils;
import lombok.extern.slf4j.Slf4j;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.hadoop.yarn.webapp.hamlet.Hamlet;
import redis.clients.jedis.Jedis;

import java.io.IOException;

import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToC1Bean;
import static com.sigmob.realtime.utils.MapUtilsPlus.c1BeanToBytes;
import static com.sigmob.realtime.utils.MergeUtils.mergeColumns;

/**
 * @author: guanchen.yang
 * @date: 2022-04-14 16:05
 **/
@Slf4j
public class HandleC1DataProcessFunc extends KeyedProcessFunction<C1DwdDataUniqueKey, C1DwdDataBean, C1DwdDataBean> {


    private Jedis jedis;

    private OutputTag<C1DwdDataBean> unusualData;

    private ParameterTool params;


    public HandleC1DataProcessFunc(OutputTag<C1DwdDataBean> unusualData, ParameterTool params) {
        this.unusualData = unusualData;
        this.params = params;
    }


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 初始化redis链接
        JedisUtils.init(params);
//        jedis = new Jedis(params.get(C1_REDIS_HOST), Integer.parseInt(params.get(C1_REDIS_PORT)), Integer.parseInt(params.get(C1_REDIS_TIMEOUT)));
//        jedis.auth(params.get(C1_REDIS_AUTH));
    }

    @Override
    public void close() throws Exception {
        super.close();
//        JedisUtils.close();
    }

    @Override
    public void processElement(C1DwdDataBean c1DwdDataBean, Context context, Collector<C1DwdDataBean> collector) throws Exception {
        String source = c1DwdDataBean.getSource();
        String category = c1DwdDataBean.getCategory();
        String vid = c1DwdDataBean.getVid();

        if (REQUEST_EVENT.equals(category)) {
            collector.collect(c1DwdDataBean);
        }

        try {
            jedis = JedisUtils.getJedisResource(DEFAULT_POOL_NAME);
            // 处理非3号点事件
            if (!LOG_3.equals(source)) {
                String redisUnusualKey = String.format(C1_REDIS_UNUSUAL_CATEGORY_KEY, category.contains(CLICK_EVENT) ? CLICK_EVENT : category, vid);
                String responseRedisKey = String.format(C1_REDIS_CATEGORY_KEY, RESPONSE_EVENT, vid);
                // 打宽8号点曝光、返回事件的数据
                // 将匹配不上返回状态的曝光、点击数据 输出到侧边流 并在redis上搭上标记
                if (START_EVENT.equals(category) || category.contains(CLICK_EVENT)) {
                    if (!jedis.exists(responseRedisKey.getBytes())) {
                        if (c1DwdDataBean.getData_flag() == null) {
                            jedis.setex(redisUnusualKey.getBytes(), params.getInt(C1_UNUSUAL_RETRY_DATA_TIMEOUT), "1".getBytes());
                            c1DwdDataBean.setData_flag(System.currentTimeMillis());
                        }
                        context.output(unusualData, c1DwdDataBean);
                    } else {
                        C1DwdDataBean dataResponseState = bytesToC1Bean(jedis.get(responseRedisKey.getBytes()));
                        if (dataResponseState != null) {
                            mergeColumns(c1DwdDataBean, dataResponseState);
                        }
                        updateState(c1DwdDataBean, jedis, params);
                        collector.collect(c1DwdDataBean);
                    }
                } else {
                    if (!ACTIVE_EVENT.equals(c1DwdDataBean.getCategory()) && !DPBACK_EVENT.equals(c1DwdDataBean.getCategory())) {
                        if (jedis.exists(responseRedisKey.getBytes())) {
                            C1DwdDataBean responseDwdDataBean = bytesToC1Bean(jedis.get(responseRedisKey.getBytes()));
                            if (responseDwdDataBean != null) {
                                mergeColumns(c1DwdDataBean, responseDwdDataBean);
                            }
                        }
                    }

                    // 打宽8号点激活事件
                    if (ACTIVE_EVENT.equals(c1DwdDataBean.getCategory()) || DPBACK_EVENT.equals(c1DwdDataBean.getCategory())) {
                        String clickRedisKey = String.format(C1_REDIS_CATEGORY_KEY, CLICK_EVENT, vid);
                        String startRedisKey = String.format(C1_REDIS_CATEGORY_KEY, START_EVENT, vid);
                        if (jedis.exists(startRedisKey.getBytes())) {
                            C1DwdDataBean c1StartDwdDataBean = bytesToC1Bean(jedis.get(startRedisKey.getBytes()));
                            if (c1StartDwdDataBean != null) {
                                mergeColumns(c1DwdDataBean, c1StartDwdDataBean);
                            }
                        } else if (jedis.exists(clickRedisKey.getBytes())) {
                            C1DwdDataBean c1ClickDwdBean = bytesToC1Bean(jedis.get(clickRedisKey.getBytes()));
                            if (c1ClickDwdBean != null) {
                                mergeColumns(c1DwdDataBean, c1ClickDwdBean);
                            }
                        }
                    }
                    collector.collect(c1DwdDataBean);
                }
            } else {
                // 状态更新
                if (RESPONSE_EVENT.equals(c1DwdDataBean.getCategory())) {
                    updateState(c1DwdDataBean, jedis, params);
                    collector.collect(c1DwdDataBean);
                }

            }
        } catch (IOException e) {
            log.error("Process C1Dwd error: " + e.getMessage());
            e.printStackTrace();
            SkyBookUtils.sendMessage(params.get(C1_SKY_BOOK_ROBOT_TOKEN), "C1", DateUtilsPlus.getNowTime(), "Process C1Dwd error: " + e.getMessage());
        } finally {
            if (jedis != null) {
                jedis.close();
            }
        }


    }

    /**
     * 更新状态
     *
     * @param value
     * @throws IOException
     */
    private void updateState(C1DwdDataBean value, Jedis jedis, ParameterTool params) throws Exception {
        if (LOG_3.equals(value.getSource())) {
            // 3号点更新返回事件的redis信息
            if (RESPONSE_EVENT.equals(value.getCategory())) {
                jedis.setex(String.format(C1_REDIS_CATEGORY_KEY, value.getCategory(), value.getVid()).getBytes(), params.getInt(C1_REDIS_RESPONSE_EXPIRE_TIME), c1BeanToBytes(value));
//                response3State.update(value);
            }
        } else {
            // 更新点击事件的redis信息
            if (value.getCategory().contains(CLICK_EVENT)) {
                jedis.setex(String.format(C1_REDIS_CATEGORY_KEY, CLICK_EVENT, value.getVid()).getBytes(), params.getInt(C1_REDIS_CLICK_EXPIRE_TIME), c1BeanToBytes(value));
//                click8State.update(value);
            }
            if (value.getCategory().contains(START_EVENT)) {
                jedis.setex(String.format(C1_REDIS_CATEGORY_KEY, START_EVENT, value.getVid()).getBytes(), params.getInt(C1_REDIS_START_EXPIRE_TIME), c1BeanToBytes(value));

            }

        }
    }


}
