package com.sigmob.realtime.source;

import com.sigmob.realtime.bean.DwdMetaData;
import com.sigmob.realtime.bean.MetaDataConfigBean;
import com.sigmob.realtime.utils.DateUtilsPlus;
import com.sigmob.realtime.utils.MysqlUtils;
import com.sigmob.realtime.utils.SkyBookUtils;
import org.apache.commons.io.FileUtils;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.File;
import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.DQL_DWD_META_DATA;
import static com.sigmob.realtime.conf.DwdPropertiesConfig.DWD_SKY_BOOK_ROBOT_TOKEN;

/**
 * @author: guanchen.yang
 * @date: 2022-08-17 19:16
 **/
public class DwdMetaDataBroadcastSource extends RichSourceFunction<MetaDataConfigBean> {

    private ParameterTool params;

    private Connection connection;

    private String numberPoint;

    private String dwdMetaSql;

    private PreparedStatement preparedStatement;

    private volatile boolean isRunning = true;

    private final Long interval = 1000L * 60 * 5;


    public DwdMetaDataBroadcastSource(ParameterTool params, String dwdMetaSql) {
        this.params = params;
        this.dwdMetaSql = dwdMetaSql;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        connection = MysqlUtils.init(params);

        preparedStatement = connection.prepareStatement(dwdMetaSql);
    }


    @Override
    public void run(SourceContext<MetaDataConfigBean> ctx) throws Exception {
        while (isRunning) {
            try {


                ResultSet resultSet = preparedStatement.executeQuery();

                // 每个打宽的值对应的元数据信息
                Map<String, List<DwdMetaData>> widenMetaDataMap = new ConcurrentHashMap<>();

                while (resultSet.next()) {
                    String numberPoint = resultSet.getString(2);
                    long nowTimestamp = System.currentTimeMillis();
                    long addTimestamp = resultSet.getDate(8).getTime();
                    long updateTimestamp = resultSet.getDate(9).getTime();
                    long intervalLimit = 1000L * 60 * 10;
                    // 判断是否有更新操作
                    boolean isUpdate = nowTimestamp - addTimestamp < intervalLimit | nowTimestamp - updateTimestamp < intervalLimit;

                    DwdMetaData dwdMetaData = new DwdMetaData(resultSet.getString(1),
                            numberPoint,
                            resultSet.getString(3),
                            resultSet.getString(4),
                            resultSet.getString(5),
                            resultSet.getString(6),
                            resultSet.getString(7),
                            resultSet.getDate(8),
                            resultSet.getDate(9),
                            resultSet.getString(10),
                            isUpdate,
                            resultSet.getString(11),
                            resultSet.getString(12)
                    );
                    processWidenMetaData(dwdMetaData, widenMetaDataMap);

                }
//                System.out.println("widenMetaDataMap -> " + widenMetaDataMap);
                if (!widenMetaDataMap.isEmpty())
                    ctx.collect(new MetaDataConfigBean(widenMetaDataMap));
                Thread.sleep(interval);
            } catch (SQLException e) {

                MysqlUtils.init(params);
                // 预警
                SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(), "Obtain Mysql meta data error.\n" + e.getMessage());
                e.printStackTrace();
            }
        }

    }

    /**
     * 处理打宽的数据
     *
     * @param dwdMetaData      新生成的
     * @param widenMetaDataMap 已存在的
     */
    private void processWidenMetaData(DwdMetaData dwdMetaData, Map<String, List<DwdMetaData>> widenMetaDataMap) {
        // 处理携带 `|`  将打宽编码分割开
        String widenCode = dwdMetaData.getWidenCode();
        String[] widenCodes = widenCode.split("\\|");
        for (String code : widenCodes) {
            if (widenMetaDataMap.containsKey(code)) {
                List<DwdMetaData> dwdMetaDataList = new ArrayList<>(widenMetaDataMap.get(code));
                dwdMetaDataList.add(dwdMetaData);
                widenMetaDataMap.put(code, dwdMetaDataList);
            } else {
                widenMetaDataMap.put(code, Collections.singletonList(dwdMetaData));
            }
        }

    }

    @Override
    public void close() throws Exception {
        super.close();
        isRunning = false;
        if (preparedStatement != null) preparedStatement.close();
        if (connection != null) connection.close();
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}
