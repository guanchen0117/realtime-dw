package com.sigmob.realtime.source;

import com.alibaba.fastjson.JSONObject;
import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.bean.MetaDataConfigBean;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.MysqlUtils;
import com.sigmob.realtime.utils.SkyBookUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.DWD_SKY_BOOK_ROBOT_TOKEN;

/**
 * @author: guanchen.yang
 * @date: 2023-06-20 15:20
 **/
public class DwdAPIPricePublicKeyBroadcastSource extends RichSourceFunction<JSONObject> {

    private ParameterTool params;

    private Connection connection;

    private String numberPoint;

    private String apiPublicKeySql;

    private PreparedStatement preparedStatement;

    private volatile boolean isRunning = true;

    private final Long interval = 1000L * 60 * 5;

    public DwdAPIPricePublicKeyBroadcastSource(ParameterTool params, String apiPublicKeySql) {
        this.params = params;
        this.apiPublicKeySql = apiPublicKeySql;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        connection = MysqlUtils.initSigmob(params);

        preparedStatement = connection.prepareStatement(apiPublicKeySql);
    }

    @Override
    public void run(SourceContext<JSONObject> ctx) throws Exception {
        while (isRunning) {
            try {


                ResultSet resultSet = preparedStatement.executeQuery();

                // 获取元数据变量
                JSONObject jsonObject = new JSONObject();

                while (resultSet.next()) {
                    String appId = resultSet.getString(1);
                    String publicKey = resultSet.getString(2);
                    jsonObject.put(appId, String.valueOf(publicKey));
                }
//                System.out.println("widenMetaDataMap -> " + widenMetaDataMap);
                ctx.collect(jsonObject);
                Thread.sleep(interval);
            } catch (SQLException e) {

                MysqlUtils.init(params);
                // 预警
                SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "Obtain Sigmob Mysql meta data error.\n" + e.getMessage());
                e.printStackTrace();
            }
        }
    }

    @Override
    public void cancel() {

    }
}
