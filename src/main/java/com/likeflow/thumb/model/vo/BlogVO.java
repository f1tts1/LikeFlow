package com.likeflow.thumb.model.vo;

import java.time.LocalDateTime;

public record BlogVO(Long id, String title, String coverImg, String content,
                     Integer thumbCount, LocalDateTime createTime, Boolean hasThumb) {
}
