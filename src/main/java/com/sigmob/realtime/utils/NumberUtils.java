package com.sigmob.realtime.utils;

/**
 * @author: guanchen.yang
 * @date: 2022-04-26 11:39
 **/
public class NumberUtils {

    public static long parseLong(String input) {
        try {
            return Long.parseLong(input);
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
