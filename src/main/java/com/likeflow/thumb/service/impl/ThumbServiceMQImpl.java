package com.likeflow.thumb.service.impl;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.config.ThumbCircuits;
import com.likeflow.thumb.monitoring.ThumbMetrics;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import com.likeflow.thumb.mapper.BlogMapper;
import com.likeflow.thumb.model.dto.thumb.DoThumbRequest;
import com.likeflow.thumb.service.ThumbService;
import com.likeflow.thumb.service.UserService;
import com.likeflow.thumb.service.mq.ThumbMqState;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.util.List;

@Service("thumbService")
@ConditionalOnProperty(name = "likeflow.thumb-mode", havingValue = "s4")
@RequiredArgsConstructor
public class ThumbServiceMQImpl implements ThumbService {
    private final UserService users;
    private final BlogMapper blogs;
    private final ThumbMqState state;
    private final ThumbCircuits circuits;
    private final ThumbMetrics metrics;

    @Override
    public Boolean doThumb(DoThumbRequest thumb, HttpServletRequest request) {
        return change(thumb, request, true);
    }

    @Override
    public Boolean undoThumb(DoThumbRequest thumb, HttpServletRequest request) {
        return change(thumb, request, false);
    }

    @Override
    public Boolean hasThumb(Long blogId, Long userId) {
        return read(userId, List.of(blogId)).getFirst();
    }

    @Override
    public List<Boolean> read(long userId, List<Long> blogIds) {
        return state.read(userId, blogIds);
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
            if (!circuits.database().executeSupplier(() -> blogs.existsById(blogId))) {
                throw ApiException.notFound("博客不存在");
            }
        } catch (CallNotPermittedException error) {
            metrics.admissionRejected("db_circuit");
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "博客校验正在恢复");
        } catch (DataAccessException error) {
            metrics.admissionRejected("db_unavailable");
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, 50300, "博客校验暂不可用");
        }
        state.change(user.getId(), blogId, like);
        return true;
    }
}
