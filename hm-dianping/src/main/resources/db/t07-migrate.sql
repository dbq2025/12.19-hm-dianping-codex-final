-- 只建新表，已有门店和历史图片均不自动分配给任何账号。
CREATE TABLE IF NOT EXISTS tb_shop_merchant (
    user_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (user_id, shop_id),
    KEY idx_shop (shop_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS tb_blog_upload (
    path VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    blog_id BIGINT UNSIGNED NULL,
    create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (path)
) ENGINE=InnoDB;
