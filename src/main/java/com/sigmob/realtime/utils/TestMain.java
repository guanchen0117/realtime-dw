package com.sigmob.realtime.utils;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * @author: guanchen.yang
 * @date: 2023-06-02 10:59
 **/
public class TestMain {
    public static void main(String[] args) throws Exception {

        String filePath = args[0];
        int batchSize = 10000;
        Jedis jedis = new Jedis("r-2ze7timz3pso34dpbg.redis.rds.aliyuncs.com", 6379);
        jedis.auth("KF92dc23d@dclvb");
        String[] listInfo = {"ad_source_channel", "vid", "request_id", "alg_video_time", "alg_calculate_ctr", "alg_calculate_cvr", "alg_is_predict", "alg_bid_type", "alg_adx_layer_id", "alg_adx_experiment_id", "alg_adx_discount_ratio", "alg_adx_bid_strategy", "alg_ecpm_target", "alg_api_state", "alg_compute_ret_r", "alg_compute_pay_r", "alg_predict_ret_r", "alg_predict_pay_r", "alg_min_price", "alg_max_price", "alg_cold_start_state", "alg_adx_experiment_bucket", "dsp_original_bid_price", "sdk_version", "alg_predict_ctr", "alg_predict_cvr", "ad_info_template_id", "alg_layer_id_unfold", "alg_experiment_bucket_type_unfold", "alg_experiment_bucket_id_unfold", "alg_experiment_id_unfold", "alg_algorithm_id_unfold", "alg_adx_predict_win_price", "alg_adx_is_predict", "alg_adx_model_id", "alg_overfitting_flow_type"};
// 从文件中读取所有行
        File file = new File(filePath);
        BufferedReader reader = new BufferedReader(new FileReader(file));
        String line;
        int count = 0;
        Pipeline pipeline = jedis.pipelined();
        while ((line = reader.readLine()) != null) {

            HashMap<String, String> redisMap = new HashMap<>();
            String[] dataInfo = line.split("\\|\\+\\|");
            for (int i = 0; i < listInfo.length; i++) {
                try {
                    redisMap.put(listInfo[i], dataInfo[i]);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
//            System.out.println("redis-Map\t" + redisMap);
            String redisKey = String.format("start_8_%s_%s_%s", redisMap.get("request_id"), redisMap.get("vid"), redisMap.get("ad_source_channel"));
            pipeline.setex(redisKey.getBytes(), 432000, mapToBytes(redisMap));

            if (++count % batchSize == 0) {
                pipeline.sync();
            }
        }

        // 如果还有剩余的命令没有执行，这里再执行一次
        if (count % batchSize != 0) {
            pipeline.sync();
        }

        reader.close();
        jedis.close();
//        // 遍历每一行
//        for (int i = 0; i < lines.size(); i++) {
//            // 将行的内容作为字符串存储到Redis
//            HashMap<String, String> data = new HashMap<>();
//
//            jedis.set("line" + i, lines.get(i));
//
//
//        }

//        HashMap<String, String> map = new HashMap<>();
//        map.put("s_effective", "0");
//        map.put("f_type", "1");
//        map.put("apps", "app_3901");
//        map.put("s_price", "100");
//        String sEffective = String.valueOf(payload.get("s_effective"));
//        String fType = String.valueOf(payload.get("f_type"));
//        String cipherText = String.valueOf(payload.get(priceKey));
//        return parseSupplyPrice(sEffective, fType, cipherText);

//        System.out.println(parseSettlePriceSupply(map, "s_price"));
//        AtomicInteger result = new AtomicInteger();
//        result.getAndIncrement();
//        String[] strs = "2000".split(",");
//        System.out.println(strs.length);
//        System.out.println(result.get());
//        String originalRevenueSql = "SELECT  SUM(revenue)          AS revenue \n" +
//                "       ,SUM(estimate_revenue) AS estimate_revenue\n" +
//                "FROM \n" +
//                "(\n" +
//                "    SELECT  SUM(revenue) AS revenue \n" +
//                "           ,0            AS estimate_revenue\n" +
//                "    FROM stat.adapi_revenue_detail_daily where ds>=? AND ds<=? AND channelid=? AND api_appid=? AND api_placement_id=? \n" +
//                "    UNION ALL\n" +
//                "    SELECT  0                                                  AS revenue\n" +
//                "           ,SUM(if(b.revenue is not null,b.revenue,a.revenue)) AS estimate_revenue\n" +
//                "    FROM \n" +
//                "    (\n" +
//                "        SELECT  ds \n" +
//                "               ,channelid \n" +
//                "               ,if(api_appid='',api_placement_id,api_appid) AS api_appid \n" +
//                "               ,api_placement_id \n" +
//                "               ,revenue\n" +
//                "        FROM stat.adapi_revenue_detail_daily where ds>=? AND ds<=? AND channelid=? AND api_appid=? AND api_placement_id=? \n" +
//                "    ) a\n" +
//                "    LEFT JOIN \n" +
//                "    (\n" +
//                "        SELECT  ds \n" +
//                "               ,channelid \n" +
//                "               ,api_appid \n" +
//                "               ,api_placement_id \n" +
//                "               ,revenue\n" +
//                "        FROM stat.adapi_revenue_detail_daily_estimate where ds>=? AND ds<=? AND channelid=? AND api_appid=? AND api_placement_id=? AND is_estimate=1 \n" +
//                "    ) b\n" +
//                "    ON (a.ds=b.ds AND a.channelid=b.channelid AND a.api_appid=b.api_appid AND a.api_placement_id=b.api_placement_id) \n" +
//                ") t";
//        System.out.println(originalRevenueSql);
    }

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
}
