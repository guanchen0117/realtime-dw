package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.bean.DwdUnusualDataBean;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.DwdJedisUtils;
import com.sigmob.realtime.utils.DwdRetryJedisUtils;
import com.sigmob.realtime.utils.SkyBookUtils;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.getRedisKey;
import static com.sigmob.realtime.process.ProcessWidenCommon.processResponseCommon;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:05
 **/
@NoArgsConstructor
@Slf4j
public class ProcessDwdUnusualData3WindowFunc extends ProcessWindowFunction<DwdDataBean, DwdDataBean, DwdDataUniqueKey, TimeWindow> {

    private ParameterTool params;

    private Jedis jedis;

    private OutputTag<DwdDataBean> retryData;

    public ProcessDwdUnusualData3WindowFunc(ParameterTool params,
                                            OutputTag<DwdDataBean> retryData) {
        this.params = params;
        this.retryData = retryData;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        DwdRetryJedisUtils.init(params);
    }

    @Override
    public void close() throws Exception {
        super.close();
//        if (jedis != null) jedis.close();
    }

    @Override
    public void process(DwdDataUniqueKey dwdDataUniqueKey, Context context, Iterable<DwdDataBean> elements, Collector<DwdDataBean> out) throws Exception {
        // TODO 1、判断redis中是否有Key 如果有则打宽, 没有的话就再次下发重试流
        try {
            jedis = DwdRetryJedisUtils.getJedisClient(DWD_RETRY_POOL_NAME);
            int expireTime = params.getInt(DWD_WIDEN_RESPONSE_EXPIRE_TIME);
//            System.out.println("****重试数据流********");
            for (DwdDataBean dwdDataBeanTmp : elements) {
                if (dwdDataBeanTmp == null) {
                    continue;
                }
                DwdDataBean dwdDataBean = processResponseCommon(dwdDataBeanTmp, params, jedis);
                Map<String, String> dwdColumns = dwdDataBean.getDwdColumns();
                Map<String, String> widenColumns = dwdDataBean.getWidenColumns();
                String redisKey3 = getRedisKey(dwdColumns, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
                if (!dwdDataBean.isWiden()) {
                    // 判定处理时间跟
                    long processTime = dwdDataBeanTmp.getProcessTime() == null ? System.currentTimeMillis() : dwdDataBeanTmp.getProcessTime();
                    dwdDataBeanTmp.setProcessTime(processTime);

                    if (System.currentTimeMillis() - processTime > params.getInt(DWD_WIDEN_REDIS_RETRY_TIME_35_10002)) {
                        dwdColumns.put(IS_WIDEN_KEY, "0");
                        dwdDataBean.setDwdColumns(dwdColumns);
                        jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
                        out.collect(dwdDataBean);
                    } else {
                        context.output(retryData, dwdDataBean);
                    }
                } else {
                    dwdColumns.put(IS_WIDEN_KEY, "1");
                    dwdDataBean.setDwdColumns(dwdColumns);
                    jedis.setex(redisKey3.getBytes(), expireTime, mapToBytes(widenColumns));
                    out.collect(dwdDataBean);
                }
            }
        } catch (Exception e) {
            log.error("DWD: Process retry data3 error" + e.getMessage());
            SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "DWD: Process retry data3 error:" + e.getMessage());
            e.printStackTrace();
        } finally {
            if (jedis != null)
                jedis.close();
        }
    }
}
