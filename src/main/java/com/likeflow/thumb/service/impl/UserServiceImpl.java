package com.likeflow.thumb.service.impl;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.mapper.UserMapper;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.service.UserService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {
    private static final String LOGIN_USER = "login_user";
    private final UserMapper userMapper;

    @Override
    public User login(long userId, HttpServletRequest request) {
        User user = userMapper.selectById(userId);
        HttpSession session = request.getSession(false);
        if (user == null) {
            if (session != null) {
                session.removeAttribute(LOGIN_USER);
            }
            throw ApiException.notFound("用户不存在");
        }
        if (session == null) {
            session = request.getSession();
        } else {
            request.changeSessionId();
        }
        session.setAttribute(LOGIN_USER, user);
        return user;
    }

    @Override
    public void logout(HttpServletRequest request) {
        HttpSession session = request.getSession(false);
        if (session != null) {
            session.invalidate();
        }
    }

    @Override
    public User getLoginUser(HttpServletRequest request) {
        HttpSession session = request.getSession(false);
        return session == null ? null : (User) session.getAttribute(LOGIN_USER);
    }
}
