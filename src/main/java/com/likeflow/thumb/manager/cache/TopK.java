package com.likeflow.thumb.manager.cache;

import java.util.List;

interface TopK {
    void record(long userId, long blogId);

    boolean contains(long userId, long blogId);

    List<Item> list();
}
