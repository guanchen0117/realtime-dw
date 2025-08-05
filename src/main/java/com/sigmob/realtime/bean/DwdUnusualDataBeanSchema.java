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
public class DwdUnusualDataBeanSchema implements DeserializationSchema<DwdUnusualDataBean>, SerializationSchema<DwdUnusualDataBean> {

    @Override
    public DwdUnusualDataBean deserialize(byte[] message) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        return JSON.parseObject(msg, DwdUnusualDataBean.class);
    }

    @Override
    public void deserialize(byte[] message, Collector<DwdUnusualDataBean> out) throws IOException {
        String msg = new String(message, Charset.forName("UTF-8"));
        out.collect(JSON.parseObject(msg, DwdUnusualDataBean.class));
    }

    @Override
    public boolean isEndOfStream(DwdUnusualDataBean dwdUnusualDataBean) {
        return false;
    }

    @Override
    public byte[] serialize(DwdUnusualDataBean element) {
        return JSON.toJSONString(element).getBytes(Charset.forName("UTF-8"));
    }

    @Override
    public TypeInformation<DwdUnusualDataBean> getProducedType() {
        return TypeInformation.of(DwdUnusualDataBean.class);
    }
}
