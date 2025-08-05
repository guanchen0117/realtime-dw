package com.sigmob.realtime.utils;

import com.sigmob.realtime.bean.C1DwdDataBean;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;

/**
 * @author: guanchen.yang
 * @date: 2022-04-15 19:02
 **/
public class StateUtil {
    public static ValueStateDescriptor<C1DwdDataBean> getValueStateDesc(String stateName, long stateTtl) {
        StateTtlConfig data1TtlConfig = StateTtlConfig
                .newBuilder(Time.days(stateTtl))
                .setUpdateType(StateTtlConfig.UpdateType.OnReadAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .cleanupInRocksdbCompactFilter(1000000L)
                .build();
        ValueStateDescriptor<C1DwdDataBean> stateDesc = new ValueStateDescriptor<>(stateName, C1DwdDataBean.class);
        stateDesc.enableTimeToLive(data1TtlConfig);
        return stateDesc;
    }
}
