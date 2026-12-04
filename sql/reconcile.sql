SELECT b.id, b.thumbCount, COUNT(t.id) AS actual
FROM blog b LEFT JOIN thumb t ON t.blogId = b.id
GROUP BY b.id, b.thumbCount
HAVING b.thumbCount <> COUNT(t.id) OR b.thumbCount < 0;

SELECT userId, blogId, COUNT(*) FROM thumb
GROUP BY userId, blogId HAVING COUNT(*) > 1;

SELECT t.id FROM thumb t
LEFT JOIN user u ON u.id = t.userId
LEFT JOIN blog b ON b.id = t.blogId
WHERE u.id IS NULL OR b.id IS NULL;
