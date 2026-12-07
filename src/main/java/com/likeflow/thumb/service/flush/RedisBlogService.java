package com.likeflow.thumb.service.flush;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.model.entity.Blog;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;
import com.likeflow.thumb.service.BlogService;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.IntStream;

@Service
@Profile("!s2-regression")
@RequiredArgsConstructor
class RedisBlogService implements BlogService {
    private final BlogMapper blogs;
    private final ThumbState states;

    @Override
    public BlogVO getBlogVOById(long blogId, User user) {
        Blog blog = blogs.selectById(blogId);
        if (blog == null) {
            throw ApiException.notFound("博客不存在");
        }
        return toView(blog, user == null ? null : states.read(user.getId(), List.of(blogId)).getFirst());
    }

    @Override
    public List<BlogVO> getBlogVOList(User user) {
        List<Blog> list = blogs.selectList(Wrappers.<Blog>lambdaQuery().orderByAsc(Blog::getId));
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
