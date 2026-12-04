package com.likeflow.thumb.service;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.model.entity.Blog;
import com.likeflow.thumb.model.entity.Thumb;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
public class BlogService {
    private final BlogMapper blogMapper;
    private final ThumbMapper thumbMapper;

    public BlogVO getBlogVOById(Long blogId, User user) {
        ApiException.requirePositiveId(blogId);
        Blog blog = blogMapper.selectById(blogId);
        if (blog == null) {
            throw ApiException.notFound("博客不存在");
        }
        Boolean hasThumb = user == null ? null : thumbMapper.exists(Wrappers.<Thumb>lambdaQuery()
                .eq(Thumb::getUserId, user.getId()).eq(Thumb::getBlogId, blogId));
        return toView(blog, hasThumb);
    }

    public List<BlogVO> getBlogVOList(User user) {
        List<Blog> blogs = blogMapper.selectList(Wrappers.<Blog>lambdaQuery().orderByAsc(Blog::getId));
        if (user == null || blogs.isEmpty()) {
            return blogs.stream().map(blog -> toView(blog, null)).toList();
        }

        Set<Long> liked = thumbMapper.selectList(Wrappers.<Thumb>lambdaQuery()
                        .select(Thumb::getBlogId)
                        .eq(Thumb::getUserId, user.getId())
                        .in(Thumb::getBlogId, blogs.stream().map(Blog::getId).toList()))
                .stream().map(Thumb::getBlogId).collect(Collectors.toSet());
        return blogs.stream().map(blog -> toView(blog, liked.contains(blog.getId()))).toList();
    }

    private BlogVO toView(Blog blog, Boolean hasThumb) {
        return new BlogVO(blog.getId(), blog.getTitle(), blog.getCoverImg(), blog.getContent(),
                blog.getThumbCount(), blog.getCreateTime(), hasThumb);
    }
}
