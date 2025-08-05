package com.sigmob.realtime.process;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.StringUtilsPlus;
import scala.tools.asm.Label;


import java.text.ParseException;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.sigmob.realtime.constant.CommonConstant.*;
import static com.sigmob.realtime.process.ProcessSettlementPrice.parseSettlePriceSupply;

/**
 * @author: guanchen.yang
 * @date: 2022-08-22 16:11
 **/
public class ProcessCommon {

    protected final static Pattern DATA_PATTERN = Pattern.compile("^([0-9a-zA-Z]+_[0-9a-zA-Z]+)\t([^\t]+?)\t([0-9]+)\t([^\t]+?)\t(20\\d{2}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})$");

    public static List<Map<String, String>> format(String originalLog, JSONObject apiPricePk) throws ParseException {
        List<Map<String, String>> formatLogList = new ArrayList<>();
        Matcher matcher = DATA_PATTERN.matcher(originalLog);
        if (matcher.matches()) {
            // TODO 1、将公共字段拆开放入Map，所有的均保留原始字段信息 2、解析信息流的数据信息 3、下发到下游
            String appId = matcher.group(1);
            String gid = matcher.group(2);
            String source = matcher.group(3);
            String payloadStr = matcher.group(4);
            String dateStr = matcher.group(5);
            // 先处理payload
            Map<String, String> rawDataMap = new HashMap<>(processPayload(payloadStr));

            // 添加公共字段
            rawDataMap.put(SERVER_TIME_KEY, dateStr);
            rawDataMap.put(SOURCE_KEY, source);
            rawDataMap.put(DS_KEY, DateUtilsPlus.fDayFormat(dateStr));
            rawDataMap.put(GID_KEY, gid);
            rawDataMap.put(APPS_KEY, appId);
            // 处理信息流
            List<Map<String, String>> payloads = processInformationMessage(rawDataMap);

            //处理信息流字段
//            if (StringUtilsPlus.isNotBlank(dspReqInfo)) {
//                payloads = processInformationMessage(rawDataMap);
//            } else {
//                payloads.add(rawDataMap);
//            }
//            formatLogList = processInformationMessage(rawDataMap, dspReqInfo);
            // 添加category字段
            for (Map<String, String> rawData : payloads) {
                // 处理操作系统
                if (appId.contains(IOS_KEY)) {
                    rawData.put(OS_KEY, "1");
                } else if (appId.contains(OHOS_KEY)) {
                    rawData.put(OS_KEY, "4");
                } else {
                    rawData.put(OS_KEY, "2");
                }

                // 处理vid
                if (StringUtilsPlus.isBlank(rawData.get(VID_KEY)) && StringUtilsPlus.isNotBlank(rawData.get(REQUEST_ID_KEY))) {
                    rawData.put(VID_KEY, rawData.get(REQUEST_ID_KEY));
                }

                // 处理设备ID
                List<String> deviceIds = Arrays.asList(rawData.get(UID_KEY), rawData.get(IDFA_KEY), rawData.get(IDFV_KEY), rawData.get(GOOGLE_AID_KEY), rawData.get(IMEI_KEY), rawData.get(ANDROID_ID_KEY), rawData.get(OAID_KEY));
                for (String deviceId : deviceIds) {
                    if (!StringUtilsPlus.isBlank(deviceId)) {
                        rawData.put(DEVICE_ID_KEY, deviceId);
                        break;
                    }
                }

                // 处理事件
                if (source.equals(NUMBER_POINT_8)) {
                    rawData.put(CATEGORY_KEY, rawData.get(EVENT_KEY));
                    rawData.put(S_PRICE_KEY, parseSettlePriceSupply(rawData, S_PRICE_KEY, apiPricePk));
                    rawData.put(O_PRICE_KEY, parseSettlePriceSupply(rawData, O_PRICE_KEY, apiPricePk));
                }

                // 处理3号点 算法相关的字段
                if (source.equals(NUMBER_POINT_3) && "1000".equals(rawData.getOrDefault(AD_SOURCE_CHANNEL_KEY, "-"))) {
                    rawData.putAll(processAlgPayload(rawData));
                }


                // 处理appid
                rawData.put(APP_ID_KEY, rawData.getOrDefault(APP_ID_KEY, appId.split("_")[1]));
                formatLogList.add(rawData);
            }
        }
        return formatLogList;

    }

    /**
     * 处理公共字段
     *
     * @param payloadStr
     * @return
     */
    public static Map<String, String> processPayload(String payloadStr) {
        HashMap<String, String> rawDataMap = new HashMap<>();
        String[] items = payloadStr.split("\\|");
        for (String column : items) {
            String[] columnInfo = column.split(ORIGINAL_LOG_COLUMN_SEPARATOR, 2);

            if (columnInfo.length != 2) {
                continue;
            }
            if (StringUtilsPlus.isBlank(columnInfo[1])) {
                continue;
            }
            rawDataMap.put(columnInfo[0], columnInfo[1]);
        }
        return rawDataMap;
    }

    /**
     * 处理算法ID的复制表
     *
     * @param rawData
     * @return
     */
    public static Map<String, String> processAlgPayload(Map<String, String> rawData) {
        Map<String, String> algDataMap = new HashMap<>();
        Map<String, Integer> layerMap = new HashMap<>();
        if (rawData.getOrDefault(LAYER_ID_KEY, "-").contains(ALGORITHM_SEPARATOR)) {
            String layerId = String.valueOf(rawData.get(LAYER_ID_KEY));
            String[] layers = layerId.split(ALGORITHM_SEPARATOR);
            // find 910 index
            for (int i = 0; i < layers.length; i++) {
                if (layers[i].equals("910"))
                    layerMap.put(layers[i], i);
            }
            // From index unfold all alg column
            if (layerMap.keySet().size() > 0) {
                Integer index = layerMap.get("910");
                if (rawData.getOrDefault(LAYER_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(LAYER_ID_KEY + ALGORITHM_SUFFIX, rawData.get(LAYER_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_ID_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_BUCKET_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_BUCKET_ID_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_BUCKET_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(EXPERIMENT_BUCKET_TYPE_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(EXPERIMENT_BUCKET_TYPE_KEY + ALGORITHM_SUFFIX, rawData.get(EXPERIMENT_BUCKET_TYPE_KEY).split(ALGORITHM_SEPARATOR)[index]);

                if (rawData.getOrDefault(ALGORITHM_ID_KEY, "-").contains(ALGORITHM_SEPARATOR))
                    algDataMap.put(ALGORITHM_ID_KEY + ALGORITHM_SUFFIX, rawData.get(ALGORITHM_ID_KEY).split(ALGORITHM_SEPARATOR)[index]);
            }
        }
        return algDataMap;
    }

    /**
     * 处理信息流的数据
     *
     * @param rawDataPayload
     * @return
     */
    public static List<Map<String, String>> processInformationMessage(Map<String, String> rawDataPayload) {
        List<Map<String, String>> result = new ArrayList<>();
        if (rawDataPayload.containsKey(INFORMATION_FLOW_KEY)) {
            JSONArray channelJSONArray = JSONArray.parseArray(rawDataPayload.get(INFORMATION_FLOW_KEY));
            for (Object o : channelJSONArray.toArray()) {
                HashMap<String, String> tempPayload = new HashMap<>(rawDataPayload);
                JSONObject channelJO = (JSONObject) o;
                int dspRequestAdCount = Integer.parseInt(channelJO.getOrDefault(INFORMATION_FLOW_DSP_REQUEST_AD_COUNT, 1).toString());
                for (Map.Entry<String, Object> entry : channelJO.entrySet()) {
                    if (!INFORMATION_FLOW_AD_LIST.equals(entry.getKey())) {
                        tempPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                    }
                }
                // 请求有返回
                String adListStr = channelJO.containsKey(INFORMATION_FLOW_AD_LIST) ? channelJO.getString(INFORMATION_FLOW_AD_LIST) : "";
                JSONArray adListJA = JSONArray.parseArray(adListStr);
                int size = adListJA == null ? 0 : adListJA.size();
                if (adListJA != null) {
                    for (Object o1 : adListJA.toArray()) {
                        JSONObject adListJO = (JSONObject) o1;
                        HashMap<String, String> tempResPayload = new HashMap<>(tempPayload);
                        for (Map.Entry<String, Object> entry : adListJO.entrySet()) {
                            tempResPayload.put(entry.getKey(), String.valueOf(entry.getValue()));
                        }
                        tempResPayload.put(RESPONSE_KEY, "1");
                        result.add(tempResPayload);
                    }
                }
                for (int i = 0; i < dspRequestAdCount - size; i++) {
                    HashMap<String, String> tempResPayload = new HashMap<>(tempPayload);
                    tempResPayload.put(VID_KEY, tempPayload.get(REQUEST_ID_KEY) + "_" + i);
                    tempResPayload.put(RESPONSE_KEY, "0");
                    result.add(tempResPayload);
                }
            }
        } else {
            result.add(rawDataPayload);
        }
        return result;
    }

    /**
     * 过滤掉value值长度大于200的值
     *
     * @param payloadMap
     */
    public static void filterPayloadValue(Map<String, String> payloadMap, Map<String, List<DwdMetaData>> dwdMetaDataMap) {
        Map<String, String> tmpMap = new HashMap<>(payloadMap);
        List<String> dwdMetaDataList = new ArrayList<>();
        dwdMetaDataMap.forEach((widenCode, tmpList) -> tmpList.forEach(dwdMetaData -> dwdMetaDataList.add(dwdMetaData.getOriginalColumn())));
        for (String key : tmpMap.keySet()) {
            if (dwdMetaDataList.contains(key)) {
                payloadMap.remove(key);
            }
            if (tmpMap.getOrDefault(key, "").length() > 200) {
                payloadMap.remove(key);
            }
        }
    }

}
