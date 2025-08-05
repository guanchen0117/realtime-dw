package com.sigmob.realtime.utils;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import lombok.extern.slf4j.Slf4j;

import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * @author: guanchen.yang
 * @date: 2022-04-13 21:50
 **/
@Slf4j
public class SimpleDataFormatter {

    protected final static Pattern DATA_PATTERN = Pattern.compile("^([0-9a-zA-Z]+_[0-9a-zA-Z]+)\t([^\t]+?)\t([0-9]+)\t([^\t]+?)\t(20\\d{2}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})$");

    public static List<Map<String, String>> format(String input) {
        List<Map<String, String>> result = new ArrayList<>();
        Matcher matcher = DATA_PATTERN.matcher(input);
        if (matcher.matches()) {
            Map<String, String> rawPayload = new HashMap<>(64);
            String appId = matcher.group(1);
            String gid = matcher.group(2);
            String source = matcher.group(3);
            String payloadStr = matcher.group(4);
            String dateStr = matcher.group(5);

            String[] items = payloadStr.split("\\|");
            String dspReqInfo = null;
            for (String value : items) {
                if (value == null) {
                    continue;
                }
                String[] item = value.split("~", 2);
                if (item.length != 2) {
                    continue;
                }
                if (StringUtilsPlus.isBlank(item[1])) {
                    continue;
                }
                if ("dsp_req_info".equals(item[0])) {
                    dspReqInfo = item[1];
                    continue;
                }
                rawPayload.put(item[0], item[1]);
            }

            rawPayload.put("source", source);
            rawPayload.put("server_time", dateStr);
            String ds = DateUtilsPlus.fDayFormat(dateStr);
            rawPayload.put("ds", ds);
            rawPayload.put("time", dateStr);

            List<Map<String, String>> payloads = new ArrayList<>();
            //处理信息流字段
            if (StringUtilsPlus.isNotBlank(dspReqInfo)) {
                payloads = handleDspReqInfo(rawPayload, dspReqInfo);
            } else {
                payloads.add(rawPayload);
            }

            for (Map<String, String> payload : payloads) {
                //字段名映射
                columnMapping(payload);
//                time_stamp 同天用时间戳，不同用服务端时间
                String ts = generateTimestamp(payload.get("time_stamp"), dateStr);
                if (StringUtilsPlus.isBlank(ts) || "0".equals(ts)) {
                    continue;
                }
                payload.put("time_stamp", ts);
                String[] appInfo = appId.split("_");
                payload.put("app_id", appInfo[1]);
                //处理各个打点
                switch (source) {
                    case "3":
                        handleData3(payload, appId, ts);
                        break;
                    case "8":
                        handleData8(payload, appId);
                        break;
                    default:
                        continue;
                }

//                handleDeviceId(payload);
                //MapUtilsPlus.printMap(payload);

                result.add(payload);
            }
        }

        return result;
    }

    /**
     * 处理信息流的数据
     *
     * @param payload
     * @param dspReqInfo
     * @return
     */
    private static List<Map<String, String>> handleDspReqInfo(Map<String, String> payload, String dspReqInfo) {
        List<Map<String, String>> result = new ArrayList<>();
        //\" -> "
        dspReqInfo = dspReqInfo.replace("\\\\\"", "\"");
        JSONArray channelJA = JSONArray.parseArray(dspReqInfo);
        for (Object o : channelJA.toArray()) {
            HashMap<String, String> tempPayload = new HashMap<>(payload);
            JSONObject channelJO = (JSONObject) o;
            for (Map.Entry<String, Object> entry : channelJO.entrySet()) {
                if (!"ad_list".equals(entry.getKey())) {
                    tempPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
            // 请求有返回
            if (channelJO.containsKey("ad_list")) {
                String adListStr = channelJO.getString("ad_list");
                JSONArray adListJA = JSONArray.parseArray(adListStr);
                for (Object o1 : adListJA.toArray()) {
                    JSONObject adListJO = (JSONObject) o1;
                    for (Map.Entry<String, Object> entry : adListJO.entrySet()) {
                        tempPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                    }
                }
            }
            result.add(tempPayload);
        }

        return result;
    }


    /**
     * 字段名的映射关系
     *
     * @param payload
     */
    private static void columnMapping(Map<String, String> payload) {
//        for (Map.Entry<String, String> entry : columnMapping.entrySet()) {
//            MapUtilsPlus.replaceKeyName(payload, entry.getKey(), entry.getValue());
//        }
        if (payload.containsKey("event")) {
            payload.put("category", payload.get("event"));
        }

        if (StringUtilsPlus.isBlank(payload.get("vid")) && StringUtilsPlus.isNotBlank(payload.get("request_id"))) {
            payload.put("vid", payload.get("request_id"));
        }
    }


    /**
     * 处理3号点的数据
     *
     * @param payload
     * @param appId
     */
    public static void handleData3(Map<String, String> payload, String appId, String ts) {
        String[] appInfo = appId.split("_");
        payload.put("app_id", appInfo[1]);

        //os
        handleOs(payload, appId);

        payload.put("req_timestamp", ts);

        //category
        if ("1".equals(payload.get("response"))) {
            payload.put("category", "response");
        } else {
            payload.put("category", "request_not_response");
        }
    }

    /**
     * 处理8号点
     *
     * @param payload 源数据
     */
    private static void handleData8(Map<String, String> payload, String appId) {

        payload.put("app_id", appId.split("_")[1]);
        //os
        handleOs(payload, appId);

        //子广告
        handleCloseCard(payload);
        //category
        if ("skip".equals(payload.get("category"))) {
            payload.put("category", "play_interrupt");
        }
    }

    /**
     * 处理操作系统
     *
     * @param payload
     */
    private static void handleOs(Map<String, String> payload, String appId) {
        if (appId.contains("ios")) {
            payload.put("platform", "1");
        } else {
            payload.put("platform", "2");
        }
    }

    /**
     * 处理子广告
     *
     * @param payload 源数据
     */
    private static void handleCloseCard(Map<String, String> payload) {
        if (payload.containsKey("close_card")) {
            payload.put("close_card", "1");
        }
    }

    /**
     * 同天用时间戳，不同用服务端时间
     *
     * @param timestamp 客户端时间戳
     * @param dateStr   服务端时间
     * @return
     */
    private static String generateTimestamp(String timestamp, String dateStr) {
        long ts = 0;
        DateTimeFormatter ftf = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        if (StringUtilsPlus.isBlank(timestamp)) {
            try {
                ts = DateUtilsPlus.getTs(dateStr);
            } catch (ParseException e) {
                e.printStackTrace();
            }
            return String.valueOf(ts);
        }

        String clientDateStr = ftf.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(NumberUtils.parseLong(timestamp)), ZoneId.systemDefault()));
        if (!dateStr.substring(0, 10).equals(clientDateStr.substring(0, 10))) {
            try {
                ts = DateUtilsPlus.getTs(dateStr);
            } catch (ParseException e) {
                e.printStackTrace();
            }
        } else {
            ts = NumberUtils.parseLong(timestamp);
        }
        return String.valueOf(ts);
    }


}
