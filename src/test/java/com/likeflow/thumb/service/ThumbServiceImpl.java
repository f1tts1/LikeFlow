package com.likeflow.thumb.service;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.mapper.ThumbMapper;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.model.entity.Thumb;
import com.likeflow.thumb.model.entity.User;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.context.annotation.Profile;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;

@Service
@Profile("s2-regression")
@RequiredArgsConstructor
public class ThumbServiceImpl implements ThumbService {
    private final UserService userService;
    private final BlogMapper blogMapper;
    private final ThumbMapper thumbMapper;
    private final TransactionTemplate transactions;
    private final ThumbReadCache cache;

    @Override
    public Boolean doThumb(DoThumbRequest thumbRequest, HttpServletRequest request) {
        Long blogId = thumbRequest.blogId();
        User user = requireUser(blogId, request);
        return cache.write(user.getId(), () -> transactions.execute(status -> {
            lockBlog(blogId);
            Thumb thumb = new Thumb();
            thumb.setBlogId(blogId);
            thumb.setUserId(user.getId());
            try {
                requireOneRow(thumbMapper.insert(thumb));
            } catch (DuplicateKeyException failure) {
                if (failure.getMostSpecificCause() instanceof SQLException sql
                        && sql.getErrorCode() == 1062
                        && (sql.getMessage().endsWith("'thumb.idx_userId_blogId'")
                        || sql.getMessage().endsWith("'idx_userId_blogId'"))) {
                    throw new ApiException(HttpStatus.CONFLICT, 40900, "已点赞");
                }
                throw failure;
            }
            requireOneRow(blogMapper.incrementThumbCount(blogId));
            return true;
        }));
    }

    @Override
    public Boolean undoThumb(DoThumbRequest thumbRequest, HttpServletRequest request) {
        Long blogId = thumbRequest.blogId();
        User user = requireUser(blogId, request);
        return cache.write(user.getId(), () -> transactions.execute(status -> {
            lockBlog(blogId);
            int removed = thumbMapper.delete(Wrappers.<Thumb>lambdaQuery()
                    .eq(Thumb::getUserId, user.getId()).eq(Thumb::getBlogId, blogId));
            if (removed == 0) {
                throw new ApiException(HttpStatus.CONFLICT, 40900, "尚未点赞");
            }
            requireOneRow(removed);
            requireOneRow(blogMapper.decrementThumbCount(blogId));
            return true;
        }));
    }

    private User requireUser(Long blogId, HttpServletRequest request) {
        ApiException.requirePositiveId(blogId);
        User user = userService.getLoginUser(request);
        if (user == null) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, 40100, "未登录");
        }
        return user;
    }

    private void lockBlog(long blogId) {
        if (blogMapper.lockById(blogId) == null) {
            throw ApiException.notFound("博客不存在");
        }
    }

    private void requireOneRow(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Expected one affected row, got " + rows);
        }
    }
}
