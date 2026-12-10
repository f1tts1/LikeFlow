package com.likeflow.thumb.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.likeflow.thumb.model.entity.Thumb;
import org.apache.ibatis.annotations.Param;

import java.util.List;

public interface ThumbMapper extends BaseMapper<Thumb> {
    record Pair(long userId, long blogId) {}

    int batchInsert(@Param("pairs") List<Pair> pairs);

    int batchDelete(@Param("pairs") List<Pair> pairs);
}
