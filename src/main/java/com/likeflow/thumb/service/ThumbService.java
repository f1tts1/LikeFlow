package com.likeflow.thumb.service;

import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import jakarta.servlet.http.HttpServletRequest;

public interface ThumbService {
    Boolean doThumb(DoThumbRequest thumbRequest, HttpServletRequest request);

    Boolean undoThumb(DoThumbRequest thumbRequest, HttpServletRequest request);

    Boolean hasThumb(Long blogId, Long userId);
}
