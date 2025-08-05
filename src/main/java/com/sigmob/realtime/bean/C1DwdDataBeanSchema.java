package com.sigmob.realtime.bean;

import com.alibaba.fastjson.JSON;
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
public class C1DwdDataBeanSchema implements DeserializationSchema<C1DwdDataBean>, SerializationSchema<C1DwdDataBean> {

    @Override
    public C1DwdDataBean deserialize(byte[] message) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        return JSON.parseObject(msg, C1DwdDataBean.class);
    }

    @Override
    public void deserialize(byte[] message, Collector<C1DwdDataBean> out) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        out.collect(JSON.parseObject(msg, C1DwdDataBean.class));
    }

    @Override
    public boolean isEndOfStream(C1DwdDataBean c1DwdDataBean) {
        return false;
    }

    @Override
    public byte[] serialize(C1DwdDataBean element) {
        return JSON.toJSONString(element).getBytes(Charset.forName("UTF-8"));
    }

    @Override
    public TypeInformation<C1DwdDataBean> getProducedType() {
        return TypeInformation.of(C1DwdDataBean.class);
    }
}
