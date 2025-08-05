package com.sigmob.realtime.utils;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sigmob.realtime.bean.C1DwdDataBean;

import java.io.*;
import java.util.HashMap;
import java.util.Map;

/**
 * @author: guanchen.yang
 * @date: 2022-04-13 22:20
 **/
public class MapUtilsPlus {

    public static void main(String[] args) throws Exception {
        String tmpJsonStr = "{\n" +
                "    \"publisher_id\":\"1103\",\n" +
                "    \"free_disk_size\":\"0\",\n" +
                "    \"media_level\":\"1\",\n" +
                "    \"app_version\":\"1.0.0\",\n" +
                "    \"device_type\":\"4\",\n" +
                "    \"cheight\":\"1612\",\n" +
                "    \"networktype\":\"100\",\n" +
                "    \"f_type\":\"1\",\n" +
                "    \"ssp_request_id\":\"a1ddcc127fefe9032e960a38ff563ad9\",\n" +
                "    \"sdkversion\":\"3.2.0\",\n" +
                "    \"experiment_bucket_id\":\"47,53,46,84,90,90,91,90,31\",\n" +
                "    \"adx_ecpm\":\"0\",\n" +
                "    \"md5_android_id\":\"22ec961d0005d34d24782fa76c74ac41\",\n" +
                "    \"is_test\":\"0\",\n" +
                "    \"md5_oaid\":\"34b218f5d5ef9c99c8539d5a97a079cf\",\n" +
                "    \"load_type\":\"0\",\n" +
                "    \"uid_type\":\"\",\n" +
                "    \"vlist\":\"[[2043],[2126,2047,2043,2130],[1000]]\",\n" +
                "    \"algorithm_version\":\"220,220,220,0,1,0,1,1,0\",\n" +
                "    \"ip\":\"223.115.89.20\",\n" +
                "    \"s_effective\":\"1\",\n" +
                "    \"s_type\":\"1\",\n" +
                "    \"api_state\":\"-1,-1,-1,-1,-1,-1,-1,-1,-1\",\n" +
                "    \"flow_access_mode\":\"2\",\n" +
                "    \"media_percent\":\"0\",\n" +
                "    \"layer_id\":\"910,950,905,971,972,973,11,974,5\",\n" +
                "    \"mobile_sys_update_time\":\"\",\n" +
                "    \"ssp_placement_id\":\"770707\",\n" +
                "    \"adx_version\":\"3.0.0\",\n" +
                "    \"return_creative_count\":\"-1,-1,-1,-1,-1,-1,-1,-1,-1\",\n" +
                "    \"clienttype\":\"PHJ110\",\n" +
                "    \"request\":\"1\",\n" +
                "    \"server_name\":\"log.sigmob.com\",\n" +
                "    \"request_type\":\"parallel\",\n" +
                "    \"md5_imei\":\"17151c06e54f130cfa722eade28563b3\",\n" +
                "    \"is_support_http\":\"0\",\n" +
                "    \"experiment_state\":\"-1,-1,-1,-1,-1,-1,-1,-1,-1\",\n" +
                "    \"ssp_appid\":\"670910_670915\",\n" +
                "    \"platform\":\"sigmob\",\n" +
                "    \"placement_id\":\"f3d784a5828\",\n" +
                "    \"settlement\":\"3\",\n" +
                "    \"is_timeout\":\"0\",\n" +
                "    \"uid\":\"c0cd5122985f20b4\",\n" +
                "    \"expected_floor_media\":\"100\",\n" +
                "    \"device_name\":\"\",\n" +
                "    \"ecpm_target\":\"0\",\n" +
                "    \"browser\":\"QXBhY2hlLUh0dHBDbGllbnQvNC41LjEzIChKYXZhLzE3LjAuNSk\",\n" +
                "    \"udid\":\"\",\n" +
                "    \"oaid\":\"E7519C00AD9143C6B41E5617204393B505c50dfed7f136041aee546305699f5a\",\n" +
                "    \"user_agent\":\"Dalvik/2.1.0 (Linux; U; Android 12; PHJ110 Build/SP1A.210812.016)\",\n" +
                "    \"timestamp\":\"1677513897948\",\n" +
                "    \"adtype\":\"5\",\n" +
                "    \"request_ip\":\"192.168.15.81\",\n" +
                "    \"orientation\":\"0\",\n" +
                "    \"os\":\"2\",\n" +
                "    \"clientversion\":\"12.0.0\",\n" +
                "    \"support_action\":\"1,98,2,99,7\",\n" +
                "    \"experiment_id\":\"891054,895054,890554,897154,897254,897354,801154,897416,800516\",\n" +
                "    \"dev_init_time\":\"0\",\n" +
                "    \"creative_count\":\"-1,-1,-1,-1,-1,-1,-1,-1,-1\",\n" +
                "    \"total_size\":\"0\",\n" +
                "    \"is_imei_autofill\":\"1\",\n" +
                "    \"disk_size\":\"0\",\n" +
                "    \"cwidth\":\"720\",\n" +
                "    \"memory_size\":\"0\",\n" +
                "    \"dsp_req_info\":\"[{\\\"dsp_request_adcount\\\":1,\\\"api_appid\\\":\\\"26988\\\",\\\"request_elapsed_time\\\":\\\"39\\\",\\\"api_deal_id\\\":\\\"smWc6K33\\\",\\\"auction_type\\\":\\\"1\\\",\\\"ad_response\\\":\\\"0\\\",\\\"trans_adtype\\\":\\\"5\\\",\\\"change_req_network\\\":\\\"0\\\",\\\"ad_response_count\\\":\\\"0\\\",\\\"floor_price\\\":\\\"1\\\",\\\"resp_ad_type\\\":\\\"5\\\",\\\"response_count\\\":\\\"0\\\",\\\"is_silent_user\\\":\\\"0\\\",\\\"ad_source_channel\\\":\\\"2043\\\",\\\"sigdsp_version\\\":\\\"\\\",\\\"errorcode\\\":\\\"200000\\\",\\\"predict_ecpm_weight_network\\\":\\\"0.0\\\",\\\"api_placement_id\\\":\\\"f3d784a5828\\\",\\\"response\\\":\\\"0\\\",\\\"floor_price_strategy\\\":\\\"2\\\"},{\\\"dsp_request_adcount\\\":1,\\\"api_appid\\\":\\\"26323\\\",\\\"request_elapsed_time\\\":\\\"106\\\",\\\"auction_type\\\":\\\"1\\\",\\\"trans_adtype\\\":\\\"5\\\",\\\"change_req_network\\\":\\\"0\\\",\\\"ad_response_count\\\":1,\\\"floor_price\\\":\\\"100\\\",\\\"resp_ad_type\\\":\\\"5\\\",\\\"response_count\\\":1,\\\"is_silent_user\\\":\\\"0\\\",\\\"ad_source_channel\\\":\\\"2126\\\",\\\"sigdsp_version\\\":\\\"\\\",\\\"response_reason\\\":0,\\\"errorcode\\\":\\\"0\\\",\\\"predict_ecpm_weight_network\\\":\\\"0.0\\\",\\\"api_placement_id\\\":\\\"f356338b170\\\",\\\"ad_list\\\":\\\"[{\\\\\\\"reason\\\\\\\":0,\\\\\\\"alg_version\\\\\\\":\\\\\\\"\\\\\\\",\\\\\\\"raw_click_type\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"dsp_tba_price\\\\\\\":\\\\\\\"100\\\\\\\",\\\\\\\"is_override\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"dsp_back_creative_type\\\\\\\":\\\\\\\"8\\\\\\\",\\\\\\\"creat_id\\\\\\\":\\\\\\\"1677513897940\\\\\\\",\\\\\\\"vid\\\\\\\":\\\\\\\"7b5eeeed-b6b8-11ed-9c9f-00163e30a456\\\\\\\",\\\\\\\"predict_ecpm_network\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"buctet_type\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"price\\\\\\\":\\\\\\\"1179\\\\\\\",\\\\\\\"product_id\\\\\\\":\\\\\\\"com.xunmeng.pinduoduo\\\\\\\",\\\\\\\"template_type\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"alg_state\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"bid_price1\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"ad_response\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"main_material_type\\\\\\\":\\\\\\\"2\\\\\\\",\\\\\\\"ctype\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"tba_bid_price\\\\\\\":\\\\\\\"1287\\\\\\\",\\\\\\\"cust_id\\\\\\\":\\\\\\\"\\\\\\\",\\\\\\\"bid_price_from\\\\\\\":\\\\\\\"8\\\\\\\",\\\\\\\"endcard_click_type\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"can_companion_hide\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"camp_id\\\\\\\":\\\\\\\"6d305209d74384b91d294d429b663b6e\\\\\\\",\\\\\\\"play_mode\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"adver_app_id\\\\\\\":\\\\\\\"com.xunmeng.pinduoduo\\\\\\\",\\\\\\\"is_full_click_video\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"vtime\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"ad_template_id\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"exp_time\\\\\\\":\\\\\\\"7200\\\\\\\",\\\\\\\"bid_price\\\\\\\":\\\\\\\"1287\\\\\\\"}]\\\",\\\"response\\\":\\\"1\\\",\\\"floor_price_strategy\\\":\\\"3\\\"},{\\\"dsp_request_adcount\\\":1,\\\"api_appid\\\":\\\"26988\\\",\\\"request_elapsed_time\\\":\\\"64\\\",\\\"auction_type\\\":\\\"1\\\",\\\"ad_response\\\":\\\"0\\\",\\\"trans_adtype\\\":\\\"5\\\",\\\"change_req_network\\\":\\\"0\\\",\\\"ad_response_count\\\":\\\"0\\\",\\\"floor_price\\\":\\\"100\\\",\\\"resp_ad_type\\\":\\\"5\\\",\\\"response_count\\\":\\\"0\\\",\\\"is_silent_user\\\":\\\"0\\\",\\\"ad_source_channel\\\":\\\"2047\\\",\\\"sigdsp_version\\\":\\\"\\\",\\\"errorcode\\\":\\\"200000\\\",\\\"predict_ecpm_weight_network\\\":\\\"0.0\\\",\\\"api_placement_id\\\":\\\"f3d784a5828\\\",\\\"response\\\":\\\"0\\\",\\\"floor_price_strategy\\\":\\\"3\\\"},{\\\"dsp_request_adcount\\\":1,\\\"api_appid\\\":\\\"26988\\\",\\\"request_elapsed_time\\\":\\\"19\\\",\\\"auction_type\\\":\\\"1\\\",\\\"ad_response\\\":\\\"0\\\",\\\"trans_adtype\\\":\\\"5\\\",\\\"change_req_network\\\":\\\"0\\\",\\\"ad_response_count\\\":\\\"0\\\",\\\"floor_price\\\":\\\"100\\\",\\\"resp_ad_type\\\":\\\"5\\\",\\\"response_count\\\":\\\"0\\\",\\\"is_silent_user\\\":\\\"0\\\",\\\"ad_source_channel\\\":\\\"2130\\\",\\\"sigdsp_version\\\":\\\"\\\",\\\"errorcode\\\":\\\"200000\\\",\\\"predict_ecpm_weight_network\\\":\\\"0.0\\\",\\\"api_placement_id\\\":\\\"f3d784a5828\\\",\\\"response\\\":\\\"0\\\",\\\"floor_price_strategy\\\":\\\"3\\\"},{\\\"dsp_request_adcount\\\":\\\"5\\\",\\\"api_appid\\\":\\\"26988\\\",\\\"request_elapsed_time\\\":\\\"22\\\",\\\"auction_type\\\":\\\"1\\\",\\\"ad_response\\\":\\\"0\\\",\\\"trans_adtype\\\":\\\"5\\\",\\\"change_req_network\\\":\\\"0\\\",\\\"ad_response_count\\\":\\\"0\\\",\\\"floor_price\\\":\\\"100\\\",\\\"response_count\\\":\\\"0\\\",\\\"is_silent_user\\\":\\\"0\\\",\\\"ad_source_channel\\\":\\\"1000\\\",\\\"sigdsp_version\\\":\\\"6.2.2\\\",\\\"errorcode\\\":\\\"200000\\\",\\\"predict_ecpm_weight_network\\\":\\\"1.0\\\",\\\"api_placement_id\\\":\\\"f3d784a5828\\\",\\\"cold_start_stage\\\":\\\"0\\\",\\\"ad_list\\\":\\\"[{\\\\\\\"reason\\\\\\\":0,\\\\\\\"alg_version\\\\\\\":\\\\\\\"\\\\\\\",\\\\\\\"raw_click_type\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"dsp_tba_price\\\\\\\":\\\\\\\"100\\\\\\\",\\\\\\\"is_override\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"dsp_back_creative_type\\\\\\\":\\\\\\\"8\\\\\\\",\\\\\\\"creat_id\\\\\\\":\\\\\\\"1677513897940\\\\\\\",\\\\\\\"vid\\\\\\\":\\\\\\\"7b5eeeed-b6b8-11ed-9c9f-00163e30a123\\\\\\\",\\\\\\\"predict_ecpm_network\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"buctet_type\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"price\\\\\\\":\\\\\\\"1179\\\\\\\",\\\\\\\"product_id\\\\\\\":\\\\\\\"com.xunmeng.pinduoduo\\\\\\\",\\\\\\\"template_type\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"alg_state\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"bid_price1\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"ad_response\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"main_material_type\\\\\\\":\\\\\\\"2\\\\\\\",\\\\\\\"ctype\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"tba_bid_price\\\\\\\":\\\\\\\"1287\\\\\\\",\\\\\\\"cust_id\\\\\\\":\\\\\\\"\\\\\\\",\\\\\\\"bid_price_from\\\\\\\":\\\\\\\"8\\\\\\\",\\\\\\\"endcard_click_type\\\\\\\":\\\\\\\"1\\\\\\\",\\\\\\\"can_companion_hide\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"camp_id\\\\\\\":\\\\\\\"6d305209d74384b91d294d429b663b6e\\\\\\\",\\\\\\\"play_mode\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"adver_app_id\\\\\\\":\\\\\\\"com.xunmeng.pinduoduo\\\\\\\",\\\\\\\"is_full_click_video\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"vtime\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"ad_template_id\\\\\\\":\\\\\\\"0\\\\\\\",\\\\\\\"exp_time\\\\\\\":\\\\\\\"7200\\\\\\\",\\\\\\\"bid_price\\\\\\\":\\\\\\\"1287\\\\\\\"}]\\\",\\\"response\\\":\\\"1\\\",\\\"floor_price_strategy\\\":\\\"3\\\"}]\",\n" +
                "    \"carrier\":\"1\",\n" +
                "    \"device_brand\":\"\",\n" +
                "    \"commer_ecpm\":\"0\",\n" +
                "    \"appid\":\"26988\",\n" +
                "    \"pkgname\":\"com.jj.cloudplay\",\n" +
                "    \"is_closecard_rec\":\"1\",\n" +
                "    \"device_vendor\":\"OPPO\",\n" +
                "    \"android_id\":\"c0cd5122985f20b4\",\n" +
                "    \"request_id\":\"7b5ddd03-b6b8-11ed-81a3-00163e0e13e4\",\n" +
                "    \"algorithm_id\":\"55070,21005,65013,0,80026,0,61002,80034,0\",\n" +
                "    \"ssp_request_adcount\":\"5\",\n" +
                "    \"carrier_code\":\"46000\"\n" +
                "}";
        Map<String, String> jsonMap = JSON.parseObject(tmpJsonStr, new TypeReference<HashMap<String, String>>() {
        });

    }

    /**
     * 替换map的key
     *
     * @param payload 源数据
     * @param rawName 旧key
     * @param newName 新key
     */
    public static void replaceKeyName(Map<String, String> payload, String rawName, String newName) {
        if (payload.containsKey(rawName)) {
            payload.put(newName, payload.get(rawName));
            payload.remove(rawName);
        }
    }


    /**
     * Map<String, String> 转化成 byte[]且压缩
     *
     * @param dwdDataMap
     * @return
     * @throws Exception
     */
    public static byte[] mapToBytes(Map<String, String> dwdDataMap) throws Exception {
        byte[] bt = null;
        ByteArrayOutputStream os = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(os);
        oos.writeObject(dwdDataMap);
        bt = os.toByteArray();

        oos.close();
        os.close();
        return GZipUtils.compress(bt);
    }

    /**
     * 解压缩 byte[] 转化成 Map<String, String>
     *
     * @param bytes
     * @return
     * @throws Exception
     */
    public static Map<String, String> bytesToMap(byte[] bytes) throws Exception {

        ByteArrayInputStream byteInputStream = new ByteArrayInputStream(GZipUtils.decompress(bytes));
        ObjectInputStream objectInputStream = new ObjectInputStream(byteInputStream);
        return (Map<String, String>) objectInputStream.readObject();

    }

    /**
     * c1DwdDataBean 转化成 byte[]且压缩
     *
     * @param c1DwdDataBean
     * @return
     * @throws Exception
     */
    public static byte[] c1BeanToBytes(C1DwdDataBean c1DwdDataBean) throws Exception {
        byte[] bt = null;
        ByteArrayOutputStream os = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(os);
        oos.writeObject(c1DwdDataBean);
        bt = os.toByteArray();

        oos.close();
        os.close();
        return GZipUtils.compress(bt);
    }

    /**
     * 解压缩 byte[] 转化成 C1DwdDataBean
     *
     * @param bytes
     * @return
     * @throws Exception
     */
    public static C1DwdDataBean bytesToC1Bean(byte[] bytes) {
        ByteArrayInputStream byteInputStream = null;
        try {
            byteInputStream = new ByteArrayInputStream(GZipUtils.decompress(bytes));
            ObjectInputStream objectInputStream = new ObjectInputStream(byteInputStream);
            ObjectMapper objectMapper = new ObjectMapper();
            return objectMapper.convertValue(objectInputStream.readObject(), C1DwdDataBean.class);
        } catch (Exception e) {
            e.printStackTrace();
            return JSON.parseObject(bytes, C1DwdDataBean.class);
        }
    }


}
