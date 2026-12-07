package com.likeflow.thumb.service;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.model.entity.Blog;
import com.likeflow.thumb.model.entity.Thumb;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
@org.springframework.context.annotation.Profile("s2-regression")
class LegacyBlogService implements BlogService {
    private final BlogMapper blogMapper;
    private final ThumbMapper thumbMapper;
    private final ThumbReadCache cache;
    private final TransactionTemplate reads;

    LegacyBlogService(BlogMapper blogMapper, ThumbMapper thumbMapper, ThumbReadCache cache,
                       PlatformTransactionManager transactionManager) {
        this.blogMapper = blogMapper;
        this.thumbMapper = thumbMapper;
        this.cache = cache;
        reads = new TransactionTemplate(transactionManager);
        reads.setReadOnly(true);
        reads.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    }

    public BlogVO getBlogVOById(long blogId, User user) {
        if (user == null) {
            return reads.execute(transaction -> toView(requireBlog(blogId), null));
        }
        long userId = user.getId();
        return cache.read(userId, generation -> reads.execute(transaction -> {
            Blog blog = requireBlog(blogId);
            Long thumbId = cache.get(userId, generation, blogId);
            if (thumbId == null) {
                Thumb thumb = thumbMapper.selectOne(Wrappers.<Thumb>lambdaQuery().select(Thumb::getId)
                        .eq(Thumb::getUserId, userId).eq(Thumb::getBlogId, blogId));
                thumbId = thumb == null ? 0L : thumb.getId();
                cache.store(userId, generation, Map.of(blogId, thumbId));
            }
            return toView(blog, thumbId > 0);
        }));
    }

    public List<BlogVO> getBlogVOList(User user) {
        if (user == null) {
            return reads.execute(transaction -> listBlogs().stream().map(blog -> toView(blog, null)).toList());
        }
        long userId = user.getId();
        return cache.read(userId, generation -> reads.execute(transaction -> {
            List<Blog> blogs = listBlogs();
            if (blogs.isEmpty()) {
                return List.of();
            }
            List<Long> ids = blogs.stream().map(Blog::getId).toList();
            Map<Long, Long> statuses = cache.getAll(userId, generation, ids);
            List<Long> missing = ids.stream().filter(id -> !statuses.containsKey(id)).toList();
            if (!missing.isEmpty()) {
                Map<Long, Long> fromDatabase = findThumbIds(userId, missing);
                cache.store(userId, generation, fromDatabase);
                statuses.putAll(fromDatabase);
            }
            return blogs.stream().map(blog -> toView(blog, statuses.get(blog.getId()) > 0)).toList();
        }));
    }

    private Blog requireBlog(long blogId) {
        Blog blog = blogMapper.selectById(blogId);
        if (blog == null) {
            throw ApiException.notFound("博客不存在");
        }
        return blog;
    }

    private List<Blog> listBlogs() {
        return blogMapper.selectList(Wrappers.<Blog>lambdaQuery().orderByAsc(Blog::getId));
    }

    private Map<Long, Long> findThumbIds(long userId, List<Long> missing) {
        Map<Long, Long> statuses = new HashMap<>();
        missing.forEach(id -> statuses.put(id, 0L));
        thumbMapper.selectList(Wrappers.<Thumb>lambdaQuery().select(Thumb::getBlogId, Thumb::getId)
                .eq(Thumb::getUserId, userId).in(Thumb::getBlogId, missing))
                .forEach(thumb -> statuses.put(thumb.getBlogId(), thumb.getId()));
        return statuses;
    }

    private BlogVO toView(Blog blog, Boolean hasThumb) {
        return new BlogVO(blog.getId(), blog.getTitle(), blog.getCoverImg(), blog.getContent(),
                blog.getThumbCount(), blog.getCreateTime(), hasThumb);
    }
}
