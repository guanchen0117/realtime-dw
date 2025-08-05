package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataUniqueKey;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.bean.DwdUnusualDataBean;
import com.sigmob.realtime.utils.*;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessWidenCommon.getRedisKey;
import static com.sigmob.realtime.process.ProcessWidenCommon.getStartExpireTime;
import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;
import static com.sigmob.realtime.utils.MapUtilsPlus.mapToBytes;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 20:05
 **/
@NoArgsConstructor
@Slf4j
public class ProcessDwdUnusualData8WindowFunc extends ProcessWindowFunction<DwdDataBean, DwdDataBean, DwdDataUniqueKey, TimeWindow> {

    private ParameterTool params;

    private OutputTag<DwdDataBean> retryData8;

    private Jedis jedis;

    public ProcessDwdUnusualData8WindowFunc(ParameterTool params, OutputTag<DwdDataBean> retryData8) {
        this.params = params;
        this.retryData8 = retryData8;
    }


    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        DwdRetryJedisUtils.init(params);
    }

    @Override
    public void close() throws Exception {
        super.close();
    }

    @Override
    public void process(DwdDataUniqueKey dwdDataUniqueKey, Context context, Iterable<DwdDataBean> elements, Collector<DwdDataBean> out) throws Exception {
        // TODO 1、判断redis中是否有Key 如果有则打宽, 没有的话就再次下发重试流, 下发35号点的数据
        try {
            // 1、打宽8号点, 更新start的数据信息
            jedis = DwdRetryJedisUtils.getJedisClient(DWD_RETRY_POOL_NAME);
            for (DwdDataBean dwdDataBeanTmp : elements) {
                if (dwdDataBeanTmp == null) {
                    continue;
                }
                Map<String, String> dwdColumnTmp = dwdDataBeanTmp.getDwdColumns();
                Map<String, String> widenColumns = dwdDataBeanTmp.getWidenColumns() == null ? new HashMap<>() : dwdDataBeanTmp.getWidenColumns();
                String redisKey3 = getRedisKey(dwdColumnTmp, params.get(DWD_WIDEN_LOG_RESPONSE_3_10003_REDIS_KEY));
                String redisKeyStart = getRedisKey(dwdColumnTmp, params.get(DWD_WIDEN_LOG_START_8_10003_REDIS_KEY));
                String category = dwdColumnTmp.get(CATEGORY_KEY);
                String serverTime = dwdColumnTmp.get(SERVER_TIME_KEY);

                // 防止为空
                long processTime = dwdDataBeanTmp.getProcessTime() == null ? System.currentTimeMillis() : dwdDataBeanTmp.getProcessTime();

                dwdDataBeanTmp.setProcessTime(processTime);
                // 先判断redis中是否存在 再判断是否过期、存在则打宽
                if (System.currentTimeMillis() - processTime > params.getInt(DWD_WIDEN_REDIS_RESPONSE_RETRY_TIME)) {
                    dwdColumnTmp.put(IS_WIDEN_KEY, "0");
                    if (widenColumns != null) {
//                        jedis.setex(redisKeyStart.getBytes(), expireTime, mapToBytes(widenColumns));
                        dwdDataBeanTmp.setDwdColumns(dwdColumnTmp);
                        dwdDataBeanTmp.setWidenColumns(widenColumns);
                    }
                    out.collect(dwdDataBeanTmp);
//                                context.output(data8, dwdDataBeanTmp);
                } else {
                    if (!jedis.exists(redisKey3.getBytes())) {
                        context.output(retryData8, dwdDataBeanTmp);
                    } else {
                        Map<String, String> widenMap = bytesToMap(jedis.get(redisKey3.getBytes()));
                        if (widenMap != null) {
                            dwdColumnTmp.putAll(widenMap);
                            widenColumns.putAll(widenMap);
                        }
                        dwdColumnTmp.put(CATEGORY_KEY, category);
                        dwdColumnTmp.put(IS_WIDEN_KEY, "1");
                        // 更新曝光的redis数据
                        if (START_EVENT.equals(dwdColumnTmp.get(CATEGORY_KEY))) {
                            if (widenColumns != null) {
                                int expireTime = getStartExpireTime(dwdColumnTmp, params);
                                jedis.setex(redisKeyStart.getBytes(), expireTime, mapToBytes(widenColumns));
                            }
                        }
                        dwdDataBeanTmp.setDwdColumns(dwdColumnTmp);
                        dwdDataBeanTmp.setWiden(true);
                        out.collect(dwdDataBeanTmp);
                    }
                }

            }

        } catch (
                Exception e) {
            log.error("DWD: Process retry data8 error" + e.getMessage());
            SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "DWD: Process retry data8 error:" + e.getMessage());
            log.error("错误日志: " + elements.iterator().next());
            e.printStackTrace();
        } finally {
            if (jedis != null) {
                jedis.close();
            }
        }

    }
}
