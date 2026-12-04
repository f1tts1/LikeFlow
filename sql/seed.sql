START TRANSACTION;
INSERT INTO user (id, username) VALUES (101, '用户 101'), (102, '用户 102');
INSERT INTO blog (id, userId, title, content) VALUES
    (201, 101, '第一篇博客', '用于验证点赞与取消。'),
    (9007199254740993, 102, '大 ID 博客', '用于验证字符串 ID。');
COMMIT;
