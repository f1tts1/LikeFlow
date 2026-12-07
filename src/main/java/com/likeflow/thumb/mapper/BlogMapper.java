package com.likeflow.thumb.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.likeflow.thumb.model.entity.Blog;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

public interface BlogMapper extends BaseMapper<Blog> {
    @Select("SELECT EXISTS(SELECT 1 FROM blog WHERE id = #{blogId})")
    boolean existsById(long blogId);

    @Select("SELECT id FROM blog WHERE id = #{blogId} FOR UPDATE")
    Long lockById(long blogId);

    @Update("UPDATE blog SET thumbCount = thumbCount + 1 WHERE id = #{blogId}")
    int incrementThumbCount(long blogId);

    @Update("UPDATE blog SET thumbCount = thumbCount - 1 WHERE id = #{blogId} AND thumbCount > 0")
    int decrementThumbCount(long blogId);
}
