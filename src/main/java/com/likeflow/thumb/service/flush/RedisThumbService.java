package com.likeflow.thumb.service.flush;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.service.ThumbService;
import com.likeflow.thumb.service.UserService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

@Service
@Profile("!s2-regression")
@RequiredArgsConstructor
class RedisThumbService implements ThumbService {
    private final UserService users;
    private final BlogMapper blogs;
    private final ThumbState state;

    @Override
    public Boolean doThumb(DoThumbRequest thumb, HttpServletRequest request) {
        return change(thumb, request, true);
    }

    @Override
    public Boolean undoThumb(DoThumbRequest thumb, HttpServletRequest request) {
        return change(thumb, request, false);
    }

    private boolean change(DoThumbRequest thumb, HttpServletRequest request, boolean like) {
        Long blogId = thumb.blogId();
        ApiException.requirePositiveId(blogId);
        var user = users.getLoginUser(request);
        if (user == null) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, 40100, "未登录");
        }
        state.requireWritable();
        try {
            if (!blogs.existsById(blogId)) {
                throw ApiException.notFound("博客不存在");
            }
        } catch (DataAccessException error) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "博客校验暂不可用");
        }
        state.change(user.getId(), blogId, like);
        return true;
    }
}
