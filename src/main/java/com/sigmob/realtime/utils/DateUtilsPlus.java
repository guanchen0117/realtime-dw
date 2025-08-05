package com.sigmob.realtime.utils;

import com.sigmob.realtime.constant.CommonConstant;
import lombok.extern.slf4j.Slf4j;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-04-13 21:58
 **/
@Slf4j
public class DateUtilsPlus {

    public static final String TIME_FORMAT = "yyyy-MM-dd HH:mm:ss";



    private static final Map<String, ThreadLocal<SimpleDateFormat>> sdfMap = new HashMap<>();

    private static final Object LOCK_OBJ = new Object();

    public static String getNowTime() {
        return getSdf(TIME_FORMAT).format(new Date());
    }

    public static String fDayFormat(String dateString) {
        if (StringUtilsPlus.isBlank(dateString)) {
            return CommonConstant.DEFAULT_DATA_DATE;
        }
        dateString = dateString.trim();
        if (dateString.length() < 10) {
            return CommonConstant.DEFAULT_DATA_DATE;
        }
        return dateString.trim().substring(0, 10);
    }

    private static SimpleDateFormat getSdf(final String pattern) {
        ThreadLocal<SimpleDateFormat> tl = sdfMap.get(pattern);

        // 此处的双重判断和同步是为了防止sdfMap这个单例被多次put重复的sdf
        if (tl == null) {
            synchronized (LOCK_OBJ) {
                tl = sdfMap.get(pattern);
                if (tl == null) {
                    // 只有Map中还没有这个pattern的sdf才会生成新的sdf并放入map
                    log.info("put new sdf of pattern " + pattern + " to map");

                    // 这里是关键,使用ThreadLocal<SimpleDateFormat>替代原来直接new SimpleDateFormat
                    tl = ThreadLocal.withInitial(() -> {
                        log.info("thread: " + Thread.currentThread() + " init pattern: " + pattern);
                        return new SimpleDateFormat(pattern);
                    });
                    sdfMap.put(pattern, tl);
                }
            }
        }

        return tl.get();
    }

    public static long getTs(String date) throws ParseException {
        return getSdf(TIME_FORMAT).parse(date).getTime();
    }

    public static long getDiffTime(String startTime, String endTime) throws ParseException {
        SimpleDateFormat sdf = getSdf(TIME_FORMAT);
        long startTimestamp = sdf.parse(startTime).getTime();
        long endTimestamp = sdf.parse(endTime).getTime();
        return (endTimestamp - startTimestamp) / 1000;
    }
}
