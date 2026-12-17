package com.likeflow.thumb.controller;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.common.BaseResponse;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.service.UserService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/user")
@RequiredArgsConstructor
public class UserController {
    private final UserService userService;

    @GetMapping("/login")
    public BaseResponse<User> login(@RequestParam String userId, HttpServletRequest request) {
        return BaseResponse.success(userService.login(ApiException.parseId(userId), request));
    }

    @PostMapping("/logout")
    public BaseResponse<Boolean> logout(HttpServletRequest request) {
        userService.logout(request);
        return BaseResponse.success(true);
    }

    @GetMapping("/get/login")
    public BaseResponse<User> getLoginUser(HttpServletRequest request) {
        return BaseResponse.success(userService.getLoginUser(request));
    }
}
