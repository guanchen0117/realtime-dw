package com.sigmob.realtime.utils;

/**
 * @author: guanchen.yang
 * @date: 2025-07-22 23:02
 **/
import io.lettuce.core.codec.RedisCodec;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public class GzipRedisCodec implements RedisCodec<String, byte[]> {

    private final Charset charset = StandardCharsets.UTF_8;

    @Override
    public String decodeKey(ByteBuffer bytes) {
        return charset.decode(bytes).toString();
    }

    @Override
    public byte[] decodeValue(ByteBuffer bytes) {
        try {
            byte[] compressed = new byte[bytes.remaining()];
            bytes.get(compressed);

            try (ByteArrayInputStream bais = new ByteArrayInputStream(compressed);
                 GZIPInputStream gzipIn = new GZIPInputStream(bais);
                 ByteArrayOutputStream baos = new ByteArrayOutputStream()) {

                byte[] buffer = new byte[512];
                int len;
                while ((len = gzipIn.read(buffer)) != -1) {
                    baos.write(buffer, 0, len);
                }

                return baos.toByteArray();
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to decompress Redis value", e);
        }
    }

    @Override
    public ByteBuffer encodeKey(String key) {
        return charset.encode(key);
    }

    @Override
    public ByteBuffer encodeValue(byte[] value) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {

            gzipOut.write(value);
            gzipOut.finish();
            return ByteBuffer.wrap(baos.toByteArray());

        } catch (IOException e) {
            throw new RuntimeException("Failed to compress value for Redis", e);
        }
    }
}
