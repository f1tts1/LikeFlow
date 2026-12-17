package com.likeflow.thumb.controller;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.common.BaseResponse;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.service.ThumbService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.function.Supplier;

@RestController
@RequestMapping("/thumb")
public class ThumbController {
    private final ThumbService thumbService;
    private final MeterRegistry registry;
    private final Counter successCounter;
    private final Counter failureCounter;

    public ThumbController(ThumbService thumbService, MeterRegistry registry) {
        this.thumbService = thumbService;
        this.registry = registry;
        successCounter = registry.counter("thumb.success.count");
        failureCounter = registry.counter("thumb.failure.count");
        registry.counter("likeflow.thumb.requests", "action", "do", "outcome", "unknown");
        registry.counter("likeflow.thumb.requests", "action", "undo", "outcome", "unknown");
    }

    @PostMapping("/do")
    public BaseResponse<Boolean> doThumb(@RequestBody DoThumbRequest payload, HttpServletRequest request) {
        return observe("do", () -> thumbService.doThumb(payload, request));
    }

    @PostMapping("/undo")
    public BaseResponse<Boolean> undoThumb(@RequestBody DoThumbRequest payload, HttpServletRequest request) {
        return observe("undo", () -> thumbService.undoThumb(payload, request));
    }

    private BaseResponse<Boolean> observe(String action, Supplier<Boolean> work) {
        String outcome = "error";
        try {
            Boolean result = work.get();
            if (Boolean.TRUE.equals(result)) {
                outcome = "accepted";
            }
            return BaseResponse.success(result);
        } catch (ApiException error) {
            outcome = switch (error.getCode()) {
                case 40000 -> "invalid";
                case 40100 -> "unauthenticated";
                case 40400 -> "not_found";
                case 40900 -> "conflict";
                case 50300 -> "rejected";
                case 50301 -> "unknown";
                default -> "error";
            };
            throw error;
        } finally {
            registry.counter("likeflow.thumb.requests", "action", action, "outcome", outcome).increment();
            if ("do".equals(action)) {
                ("accepted".equals(outcome) ? successCounter : failureCounter).increment();
            }
        }
    }
}
