package com.likeflow.thumb.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.model.entity.Blog;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;
import com.likeflow.thumb.service.BlogService;
import com.likeflow.thumb.service.ThumbService;
import com.likeflow.thumb.service.UserService;
import com.likeflow.thumb.service.flush.ThumbState;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.IntStream;

@Service
@RequiredArgsConstructor
public class BlogServiceImpl implements BlogService {
    private final BlogMapper blogs;
    private final ThumbState states;
    private final ThumbService thumbs;
    private final UserService users;

    @Override
    public List<Blog> listById() {
        return blogs.selectList(Wrappers.<Blog>lambdaQuery().orderByAsc(Blog::getId));
    }

    @Override
    public BlogVO getBlogVOById(long blogId, HttpServletRequest request) {
        Blog blog = blogs.selectById(blogId);
        if (blog == null) {
            throw ApiException.notFound("博客不存在");
        }
        return getBlogVO(blog, users.getLoginUser(request));
    }

    @Override
    public BlogVO getBlogVO(Blog blog, User user) {
        return toView(blog, user == null ? null : thumbs.hasThumb(blog.getId(), user.getId()));
    }

    @Override
    public List<BlogVO> getBlogVOList(List<Blog> list, HttpServletRequest request) {
        User user = users.getLoginUser(request);
        if (user == null || list.isEmpty()) {
            return list.stream().map(blog -> toView(blog, null)).toList();
        }
        var liked = states.read(user.getId(), list.stream().map(Blog::getId).toList());
        return IntStream.range(0, list.size()).mapToObj(i -> toView(list.get(i), liked.get(i))).toList();
    }

    private static BlogVO toView(Blog blog, Boolean hasThumb) {
        return new BlogVO(blog.getId(), blog.getTitle(), blog.getCoverImg(), blog.getContent(),
                blog.getThumbCount(), blog.getCreateTime(), hasThumb);
    }
}
