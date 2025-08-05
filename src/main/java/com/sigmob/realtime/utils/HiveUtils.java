package com.sigmob.realtime.utils;

import com.sigmob.realtime.source.BaseDataSource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.flink.api.java.utils.ParameterTool;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static com.sigmob.realtime.conf.DwdPropertiesConfig.*;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 15:07
 **/
@Slf4j
public class HiveUtils extends BaseDataSource {
    // hive 链接初始化
    private static BasicDataSource dataSource = null;
    private static String HIVE_URL = null;
    private static String HIVE_DRIVER_NAME = null;

    /**
     * Hive 初始化
     *
     * @param params
     */
    public static void init(ParameterTool params) {

        try {
            HIVE_DRIVER_NAME = params.get(HIVE_DWD_DRIVER_NAME);
            HIVE_URL = params.get(HIVE_DWD_URL);
            dataSource = initDatabaseSource(HIVE_DRIVER_NAME, HIVE_URL);
        } catch (Exception e) {
            log.error("Hive init error > " + e.getMessage());
            SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(),
                    "Hive init error > " + e.getMessage());
        }
    }

    /**
     * Hive 链接关闭
     *
     * @param params
     */
    public static void close(ParameterTool params) {
        try {
            if (dataSource != null)
                dataSource.close();
        } catch (SQLException e) {
            log.error("Hive close error > " + e.getMessage());
            SkyBookUtils.sendMessage(params.get(DWD_SKY_BOOK_ROBOT_TOKEN), "DWD", DateUtilsPlus.getNowTime(),
                    "Hive close error > " + e.getMessage());
        }
    }

    /**
     * 修改列
     *
     * @param alterColumnsDDL
     * @throws Exception
     */
    public static void alterTable(String alterColumnsDDL) throws Exception {
        Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        statement.execute(alterColumnsDDL);
        statement.close();
        connection.close();
    }

    public static void secondAlterTable(String alterColumnsDDL) throws Exception {
        if (dataSource != null) dataSource.close();
        Thread.sleep(1000 * 30);
        dataSource = initDatabaseSource(HIVE_DRIVER_NAME, HIVE_URL);
        alterTable(alterColumnsDDL);
    }
    // hive update

    // hive
}
