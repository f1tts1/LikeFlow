package com.likeflow.thumb.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.likeflow.thumb.model.entity.Blog;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.Map;

public interface BlogMapper extends BaseMapper<Blog> {
    @Select("SELECT EXISTS(SELECT 1 FROM blog WHERE id = #{blogId})")
    @Options(timeout = 2)
    boolean existsById(long blogId);

    int batchUpdateThumbCount(@Param("countMap") Map<Long, Long> countMap);
}
