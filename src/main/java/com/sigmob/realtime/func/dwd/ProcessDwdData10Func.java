package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.utils.DwdJedisUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessETL1.process1DataLog;
import static com.sigmob.realtime.process.ProcessETL5.process5DataLog;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 21:37
 **/
public class ProcessDwdData10Func extends ProcessFunction<DwdDataConfigBean, DwdDataBean> {

    private Jedis jedis;

    private ParameterTool params;



    public ProcessDwdData10Func(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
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

        Map<String, List<DwdMetaData>> dwdMetaDataMap =
                null;
        try {
            dwdMetaDataMap = value.getMetaDataConfigBean().getMetaDataConfig();
            // 扩展列
            if (NUMBER_POINT_10.equals(source)) {
                out.collect(process5DataLog(payload, dwdMetaDataMap));
            }
        } catch (Exception e) {
            e.printStackTrace();
        }


    }


}
