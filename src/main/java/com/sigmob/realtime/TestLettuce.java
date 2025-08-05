package com.sigmob.realtime;

import com.sigmob.realtime.utils.GzipRedisCodec;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.ByteArrayCodec;

import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static com.sigmob.realtime.utils.MapUtilsPlus.bytesToMap;

/**
 * @author: guanchen.yang
 * @date: 2025-07-22 23:11
 **/
public class TestLettuce {
    public static void main(String[] args) {

        String redisKey = args[0];

        RedisURI redisNew = RedisURI.builder()
                .withHost("r-2ze5e9zajnxspd5vrd.redis.rds.aliyuncs.com")
                .withPort(6379)
                .withPassword("Sigmob123!")
                .withTimeout(Duration.of(1, ChronoUnit.SECONDS))
                .build();
        RedisClient client = RedisClient.create(redisNew);
        StatefulRedisConnection<String, byte[]> connection = client.connect(new GzipRedisCodec());
        RedisCommands<String, byte[]> commands = connection.sync();

        // 从 Redis 读取 gzip 压缩的 byte[]
        byte[] compressed = commands.get(redisKey);

        try {
            if (compressed != null) {
                System.out.println("解压前：" + System.currentTimeMillis());
                System.out.println(bytesToMap(compressed));
                System.out.println("解压后：" + System.currentTimeMillis());
            } else {
                System.out.println("键不存在或为空");
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
