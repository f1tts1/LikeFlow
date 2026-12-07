package com.likeflow.thumb.service;

import com.likeflow.thumb.model.entity.User;
import com.likeflow.thumb.model.vo.BlogVO;

import java.util.List;

public interface BlogService {
    BlogVO getBlogVOById(long blogId, User user);
    List<BlogVO> getBlogVOList(User user);
}
