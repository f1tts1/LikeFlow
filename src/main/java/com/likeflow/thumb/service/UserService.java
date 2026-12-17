package com.likeflow.thumb.service;

import com.likeflow.thumb.model.entity.User;
import jakarta.servlet.http.HttpServletRequest;

public interface UserService {
    User login(long userId, HttpServletRequest request);

    void logout(HttpServletRequest request);

    User getLoginUser(HttpServletRequest request);
}
