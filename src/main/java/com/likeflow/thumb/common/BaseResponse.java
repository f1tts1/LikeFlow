package com.likeflow.thumb.common;

public record BaseResponse<T>(int code, T data, String message) {
    public static <T> BaseResponse<T> success(T data) {
        return new BaseResponse<>(0, data, "ok");
    }
}
