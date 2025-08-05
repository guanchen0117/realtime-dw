package com.sigmob.realtime.func.dwd;

import com.sigmob.realtime.bean.DwdDataConfigBean;
import com.sigmob.realtime.bean.MetaDataConfigBean;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.util.Map;

import static com.sigmob.realtime.constant.CommonConstant.META_DATA_CONFIG_MAP_STATE_KEY;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 19:42
 **/
@Slf4j
@NoArgsConstructor
public class ProcessBroadCastDwdDataFunc extends BroadcastProcessFunction<Map<String, String>, MetaDataConfigBean, DwdDataConfigBean> {

    private MapStateDescriptor<String, MetaDataConfigBean> mapStateDescriptor;
    private String source;

    public ProcessBroadCastDwdDataFunc(MapStateDescriptor<String, MetaDataConfigBean> mapStateDescriptor, String source) {
        this.mapStateDescriptor = mapStateDescriptor;
        this.source = source;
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
    public void processElement(Map<String, String> value, ReadOnlyContext ctx, Collector<DwdDataConfigBean> out) throws Exception {
        final ReadOnlyBroadcastState<String, MetaDataConfigBean> metaDataBroadcastState = ctx.getBroadcastState(mapStateDescriptor);

        if (metaDataBroadcastState.contains(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source))) {
            out.collect(new DwdDataConfigBean(value, metaDataBroadcastState.get(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source))));
        }
    }

    @Override
    public void processBroadcastElement(MetaDataConfigBean metaDataConfigBean, Context ctx, Collector<DwdDataConfigBean> out) throws Exception {
        BroadcastState<String, MetaDataConfigBean> broadcastState = ctx.getBroadcastState(mapStateDescriptor);
        broadcastState.put(String.format(META_DATA_CONFIG_MAP_STATE_KEY, source), metaDataConfigBean);
    }
}
