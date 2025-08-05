package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataBean;
import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.DwdMetaData;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

import java.util.List;
import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.RESPONSE_KEY;
import static com.sigmob.realtime.process.ProcessETL3.process3RequestDataLog;

/**
 * @author: guanchen.yang
 * @date: 2024-06-20 17:16
 **/
public class ProcessNoKeyFunc extends ProcessFunction<DwdDataConfigBean, DwdDataBean> {


    private OutputTag<DwdDataConfigBean> responseData;

    public ProcessNoKeyFunc(OutputTag<DwdDataConfigBean> responseData) {
        this.responseData = responseData;
    }

    @Override
    public void processElement(DwdDataConfigBean value, ProcessFunction<DwdDataConfigBean, DwdDataBean>.Context ctx, Collector<DwdDataBean> out) throws Exception {
        Map<String, String> payload = value.getPayload();
        if ("1".equals(payload.get(RESPONSE_KEY))) {

            ctx.output(responseData, value);
        } else {
            Map<String, List<DwdMetaData>> metaDataConfig = value.getMetaDataConfigBean().getMetaDataConfig();
            DwdDataBean dwdDataBean = new DwdDataBean();
            process3RequestDataLog(payload, metaDataConfig, dwdDataBean);

            out.collect(dwdDataBean);
        }
    }
}
