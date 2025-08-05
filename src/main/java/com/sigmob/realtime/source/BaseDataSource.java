package com.sigmob.realtime.source;

import org.apache.commons.dbcp2.BasicDataSource;

/**
 * @author: guanchen.yang
 * @date: 2022-08-29 15:22
 **/
public class BaseDataSource {

    protected static BasicDataSource initDatabaseSource(String driverName, String url) {

        BasicDataSource dataSource = new BasicDataSource();
        dataSource.setDriverClassName(driverName);
        dataSource.setUrl(url);

        dataSource.setInitialSize(1);
        dataSource.setMinIdle(1);
        dataSource.setMaxIdle(3);
        dataSource.setMaxTotal(3);
        dataSource.setMaxWaitMillis(-1);

        dataSource.setTestOnBorrow(false);
        dataSource.setTestOnReturn(true);
        dataSource.setTestWhileIdle(true);
        dataSource.setTimeBetweenEvictionRunsMillis(1000 * 60 * 10);  //每30分钟运行一次空闲连接回收器
        dataSource.setMinEvictableIdleTimeMillis(1000 * 60 * 30);  //池中的连接空闲90分钟后被回收,默认值就是30分钟

        return dataSource;
    }
}
