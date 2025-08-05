package com.sigmob.realtime.conf;

import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.Properties;

/**
 * @author: guanchen.yang
 * @date: 2022-04-15 19:19
 **/
public class KafkaConfigPlus {

    public static Properties getKafkaSinkProp() {
        Properties prop = new Properties();
        prop.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, String.valueOf(1000 * 60 * 10));
//        prop.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, );
        prop.put(ProducerConfig.RETRIES_CONFIG, "3");
//        prop.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
//        prop.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        prop.put(ProducerConfig.ACKS_CONFIG, "1");
        prop.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
//        prop.put(ProducerConfig.LINGER_MS_CONFIG, 1);
//        prop.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
//        prop.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        return prop;
    }
}
