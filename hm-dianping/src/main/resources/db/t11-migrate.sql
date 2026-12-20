-- Stop writes first. For existing likes import verified Redis members before retrying.
CREATE TABLE IF NOT EXISTS tb_blog_like (
  blog_id BIGINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  liked_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY(blog_id,user_id),
  KEY idx_like_time(blog_id,liked_at,user_id)
) ENGINE=InnoDB;

DROP TEMPORARY TABLE IF EXISTS t11_guard;
CREATE TEMPORARY TABLE t11_guard(ok INT PRIMARY KEY);
INSERT INTO t11_guard VALUES(0);
-- Fail on conflicting history before changing counts or constraints.
INSERT INTO t11_guard SELECT 0 WHERE EXISTS (
 SELECT 1 FROM tb_follow GROUP BY user_id,follow_user_id HAVING COUNT(*)>1
) OR EXISTS (
 SELECT 1 FROM tb_blog b WHERE liked IS NULL OR liked<>(SELECT COUNT(*) FROM tb_blog_like l WHERE l.blog_id=b.id)
) OR EXISTS (
 SELECT 1 FROM tb_blog_comments c LEFT JOIN tb_blog b ON b.id=c.blog_id LEFT JOIN tb_user u ON u.id=c.user_id
 WHERE b.id IS NULL OR u.id IS NULL OR c.status IS NULL OR c.status NOT IN (0,1,2,3)
) OR EXISTS (
 SELECT 1 FROM tb_blog_like l LEFT JOIN tb_blog b ON b.id=l.blog_id LEFT JOIN tb_user u ON u.id=l.user_id
 WHERE b.id IS NULL OR u.id IS NULL
) OR EXISTS (
 SELECT 1 FROM tb_follow f LEFT JOIN tb_user u ON u.id=f.user_id LEFT JOIN tb_user v ON v.id=f.follow_user_id
 WHERE u.id IS NULL OR v.id IS NULL
);
DROP TEMPORARY TABLE t11_guard;
SET @ddl=IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_follow' AND index_name='uk_follow_pair'),'SELECT 1','ALTER TABLE tb_follow ADD UNIQUE INDEX uk_follow_pair(user_id,follow_user_id)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
SET @ddl=IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_blog_comments' AND index_name='idx_comment_page'),'SELECT 1','ALTER TABLE tb_blog_comments ADD INDEX idx_comment_page(blog_id,status,parent_id,id)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
UPDATE tb_blog b SET comments=(SELECT COUNT(*) FROM tb_blog_comments c WHERE c.blog_id=b.id AND c.status=0 AND c.parent_id=0);
