package com.sigmob.realtime.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.nio.charset.Charset;

/**
 * @author: guanchen.yang
 * @date: 2022-04-15 19:48
 **/
public class DwdDataBeanSchema implements DeserializationSchema<DwdDataBean>, SerializationSchema<DwdDataBean> {

    @Override
    public DwdDataBean deserialize(byte[] message) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        return JSON.parseObject(msg, DwdDataBean.class);
    }

    @Override
    public void deserialize(byte[] message, Collector<DwdDataBean> out) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        out.collect(JSON.parseObject(msg, DwdDataBean.class));
    }

    @Override
    public boolean isEndOfStream(DwdDataBean dwdDataBean) {
        return false;
    }

    @Override
    public byte[] serialize(DwdDataBean element) {
        return JSON.toJSONString(element).getBytes(Charset.forName("UTF-8"));
    }

    @Override
    public TypeInformation<DwdDataBean> getProducedType() {
        return TypeInformation.of(DwdDataBean.class);
    }
}
