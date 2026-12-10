package com.likeflow.thumb.util;

public final class RedisKeyUtil {
    private RedisKeyUtil() {}

    public static String prefix(String epoch) {
        return "likeflow:s3:" + epoch + ":";
    }

    public static String userKey(String prefix, String userId) {
        return prefix + "user:" + userId;
    }
}
