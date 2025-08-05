package com.sigmob.realtime.func.dwd;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.ApiPriceConfigBean;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;


import static com.sigmob.realtime.constant.CommonConstant.SUPPLY_API_PRICE_PUBLIC_KEY;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 19:42
 **/
@Slf4j
@NoArgsConstructor
public class ProcessBroadCastApiPriceFunc extends BroadcastProcessFunction<String, JSONObject, ApiPriceConfigBean> {
    private MapStateDescriptor<String, JSONObject> mapStateDescriptor;

    public ProcessBroadCastApiPriceFunc(MapStateDescriptor<String, JSONObject> mapStateDescriptor) {
        this.mapStateDescriptor = mapStateDescriptor;
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<ApiPriceConfigBean> out) throws Exception {
        final ReadOnlyBroadcastState<String, JSONObject> metaDataBroadcastState = ctx.getBroadcastState(mapStateDescriptor);

        if (metaDataBroadcastState.contains(SUPPLY_API_PRICE_PUBLIC_KEY)) {
            out.collect(new ApiPriceConfigBean(value, metaDataBroadcastState.get(SUPPLY_API_PRICE_PUBLIC_KEY)));
        }
    }

    @Override
    public void processBroadcastElement(JSONObject value, Context ctx, Collector<ApiPriceConfigBean> out) throws Exception {
        BroadcastState<String, JSONObject> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        broadcastState.put(SUPPLY_API_PRICE_PUBLIC_KEY, value);
    }

//    private MapStateDescriptor<String, MetaDataConfigBean> mapStateDescriptor;
//    private String source;
//

//
//    @Override
//    public void open(Configuration parameters) throws Exception {
//        super.open(parameters);
//    }
//
//    @Override
//    public void close() throws Exception {
//        super.close();
//    }
//
//    @Override
//    public void processElement(Map<String, String> value, ReadOnlyContext ctx, Collector<DwdDataConfigBean> out) throws Exception {
//        final ReadOnlyBroadcastState<String, MetaDataConfigBean> metaDataBroadcastState = ctx.getBroadcastState(mapStateDescriptor);
//
//        if (metaDataBroadcastState.contains(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source))) {
//            out.collect(new DwdDataConfigBean(value, metaDataBroadcastState.get(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source))));
//        }
//    }
//
//    @Override
//    public void processBroadcastElement(MetaDataConfigBean metaDataConfigBean, Context ctx, Collector<DwdDataConfigBean> out) throws Exception {
//        BroadcastState<String, MetaDataConfigBean> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
//        broadcastState.put(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source), metaDataConfigBean);
//    }
}
