package com.likeflow.thumb.service;

import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import jakarta.servlet.http.HttpServletRequest;

import java.util.List;

public interface ThumbService {
    Boolean doThumb(DoThumbRequest thumbRequest, HttpServletRequest request);

    Boolean undoThumb(DoThumbRequest thumbRequest, HttpServletRequest request);

    Boolean hasThumb(Long blogId, Long userId);

    List<Boolean> read(long userId, List<Long> blogIds);
}
