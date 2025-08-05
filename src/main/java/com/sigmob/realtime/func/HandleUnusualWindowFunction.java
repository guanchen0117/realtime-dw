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
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;


import static com.sigmob.realtime.conf.PropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToC1Bean;
import static com.sigmob.realtime.utils.MergeUtils.mergeColumns;

/**
 * @author: guanchen.yang
 * @date: 2022-06-08 18:51
 **/
@Slf4j
public class HandleUnusualWindowFunction extends
        ProcessWindowFunction<C1DwdDataBean, C1DwdDataBean, C1DwdDataUniqueKey, TimeWindow> {

    private ParameterTool params;

    private Jedis jedis;

    private OutputTag<C1DwdDataBean> retryDataCycle;

    public HandleUnusualWindowFunction(OutputTag<C1DwdDataBean> retryDataCycle, ParameterTool params) {
        this.params = params;
        this.retryDataCycle = retryDataCycle;
    }


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        JedisUtils.init(params);
    }

    @Override
    public void process(C1DwdDataUniqueKey c1DwdDataUniqueKey, Context context, Iterable<C1DwdDataBean> elements, Collector<C1DwdDataBean> out) throws Exception {

        try {
            jedis = JedisUtils.getJedisResource(DEFAULT_POOL_NAME);
            String responseKey = String.format(C1_REDIS_CATEGORY_KEY, RESPONSE_EVENT, c1DwdDataUniqueKey.getVid());
            for (C1DwdDataBean c1DwdDataBean : elements) {
                if (c1DwdDataBean == null) {
                    continue;
                }
                // redis中还是没有的话 就继续下发到侧输出流
                if (!jedis.exists(responseKey.getBytes())) {
                    long unusualDataFlagTime = c1DwdDataBean.getData_flag() == null ? System.currentTimeMillis() : c1DwdDataBean.getData_flag();
                    if (System.currentTimeMillis() - unusualDataFlagTime > params.getInt(C1_UNUSUAL_RETRY_DATA_TIMEOUT) * 1000L) {
                        c1DwdDataBean.setData_flag(unusualDataFlagTime);
                        out.collect(c1DwdDataBean);
                    } else {
                        context.output(retryDataCycle, c1DwdDataBean);
                    }
                } else {
                    C1DwdDataBean responseC1DwdBean = bytesToC1Bean(jedis.get(responseKey.getBytes()));
                    mergeColumns(c1DwdDataBean, responseC1DwdBean);
                    // 更新点击、曝光状态
                    if (c1DwdDataBean.getCategory().contains(CLICK_EVENT)) {
                        jedis.setex(String.format(C1_REDIS_CATEGORY_KEY, CLICK_EVENT, c1DwdDataBean.getVid()).getBytes(), params.getInt(C1_REDIS_CLICK_EXPIRE_TIME), JSON.toJSONString(c1DwdDataBean).getBytes());
                    }
                    if (c1DwdDataBean.getCategory().contains(START_EVENT)){
                        jedis.setex(String.format(C1_REDIS_CATEGORY_KEY, START_EVENT, c1DwdDataBean.getVid()).getBytes(), params.getInt(C1_REDIS_START_EXPIRE_TIME), JSON.toJSONString(c1DwdDataBean).getBytes());

                    }
                    out.collect(c1DwdDataBean);
                }
            }
        } catch (Exception e) {
            log.error("Process retry data error" + e.getMessage());
            SkyBookUtils.sendMessage(params.get(C1_SKY_BOOK_ROBOT_TOKEN), "C1", DateUtilsPlus.getNowTime(), "Process retry data error:" + e.getMessage());
            e.printStackTrace();
        } finally {
            if (jedis != null) {
                jedis.close();
            }
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
//        JedisUtils.close();
    }
}
