package com.likeflow.thumb.controller;

import com.likeflow.thumb.common.ApiException;
import com.likeflow.thumb.common.BaseResponse;
import com.likeflow.thumb.model.vo.BlogVO;
import com.likeflow.thumb.service.BlogService;
import com.likeflow.thumb.service.UserService;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/blog")
@RequiredArgsConstructor
public class BlogController {
    private final BlogService blogService;
    private final UserService userService;

    @GetMapping("/get")
    public BaseResponse<BlogVO> get(@RequestParam String blogId, HttpServletRequest request) {
        return BaseResponse.success(blogService.getBlogVOById(ApiException.parseId(blogId), userService.getLoginUser(request)));
    }

    @GetMapping("/list")
    public BaseResponse<List<BlogVO>> list(HttpServletRequest request) {
        return BaseResponse.success(blogService.getBlogVOList(userService.getLoginUser(request)));
    }
}
