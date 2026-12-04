package com.likeflow.thumb.common;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {
    @ExceptionHandler(ApiException.class)
    ResponseEntity<BaseResponse<Void>> businessError(ApiException error) {
        return response(error.getStatus(), error.getCode(), error.getMessage());
    }

    @ExceptionHandler({MissingServletRequestParameterException.class,
            MethodArgumentTypeMismatchException.class, HttpMessageNotReadableException.class})
    ResponseEntity<BaseResponse<Void>> invalidRequest(Exception error) {
        return response(HttpStatus.BAD_REQUEST, 40000, "请求参数错误");
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<BaseResponse<Void>> unexpectedError(RuntimeException error) {
        log.error("LikeFlow request failed", error);
        return response(HttpStatus.INTERNAL_SERVER_ERROR, 50001, "操作失败");
    }

    private ResponseEntity<BaseResponse<Void>> response(HttpStatus status, int code, String message) {
        return ResponseEntity.status(status).body(new BaseResponse<>(code, null, message));
    }
}
