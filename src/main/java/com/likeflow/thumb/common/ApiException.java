package com.likeflow.thumb.common;

import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public class ApiException extends RuntimeException {
    private final HttpStatus status;
    private final int code;

    public ApiException(HttpStatus status, int code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    public static long parseId(String value) {
        try {
            long id = Long.parseLong(value);
            requirePositiveId(id);
            return id;
        } catch (NumberFormatException error) {
            throw invalidId();
        }
    }

    public static void requirePositiveId(Long id) {
        if (id == null || id <= 0) {
            throw invalidId();
        }
    }

    private static ApiException invalidId() {
        return new ApiException(HttpStatus.BAD_REQUEST, 40000, "请求参数错误");
    }

    public static ApiException notFound(String message) {
        return new ApiException(HttpStatus.NOT_FOUND, 40400, message);
    }
}
