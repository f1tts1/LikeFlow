package com.likeflow.thumb.service;

import com.likeflow.thumb.model.entity.Blog;
import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;
import jakarta.servlet.http.HttpServletRequest;

import java.util.List;

public interface BlogService {
    List<Blog> listById();

    BlogVO getBlogVOById(long blogId, HttpServletRequest request);

    BlogVO getBlogVO(Blog blog, User loginUser);

    List<BlogVO> getBlogVOList(List<Blog> blogList, HttpServletRequest request);
}
