package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.*;
import com.sigmob.realtime.utils.DwdJedisUtils;
import com.sigmob.realtime.utils.DwdSigmobJedisUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.OPERATION_CONTROL_SWITCH;
import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessETL3.process3RequestDataLog;
import static com.sigmob.realtime.process.ProcessETL3.process3ResponseDataLog;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 21:37
 **/
public class ProcessDwdData3Func extends KeyedProcessFunction<DwdDataUniqueKey, DwdDataConfigBean, DwdDataBean> {

    private Jedis jedis;

//    private Jedis sigmobJedis;

    private ParameterTool params;



    public ProcessDwdData3Func(ParameterTool params) {
        this.params = params;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        DwdJedisUtils.init(params);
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

        Map<String, List<DwdMetaData>> dwdMetaDataMap =
                null;
        try {
            dwdMetaDataMap = value.getMetaDataConfigBean().getMetaDataConfig();
            jedis = DwdJedisUtils.getJedisResource(DWD_REDIS_POOL_NAME);
            if ("1".equals(payload.get(RESPONSE_KEY))) {
                DwdDataBean dwdDataBean = process3ResponseDataLog(payload, dwdMetaDataMap, jedis, params);
                if (jedis != null)
                    jedis.close();
                out.collect(dwdDataBean);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }

    }


}
