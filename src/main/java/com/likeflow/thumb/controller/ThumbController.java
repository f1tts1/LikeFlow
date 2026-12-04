package com.likeflow.thumb.controller;

import com.likeflow.thumb.common.BaseResponse;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.service.ThumbService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/thumb")
@RequiredArgsConstructor
public class ThumbController {
    private final ThumbService thumbService;

    @PostMapping("/do")
    public BaseResponse<Boolean> doThumb(@RequestBody DoThumbRequest payload, HttpServletRequest request) {
        return BaseResponse.success(thumbService.doThumb(payload, request));
    }

    @PostMapping("/undo")
    public BaseResponse<Boolean> undoThumb(@RequestBody DoThumbRequest payload, HttpServletRequest request) {
        return BaseResponse.success(thumbService.undoThumb(payload, request));
    }
}
