CREATE TABLE IF NOT EXISTS tb_order_redemption (
 order_id BIGINT PRIMARY KEY,
 digest BINARY(32) NOT NULL,
 expires_at TIMESTAMP NOT NULL,
 shop_id BIGINT UNSIGNED NOT NULL,
 operator_id BIGINT UNSIGNED NULL,
 UNIQUE KEY uk_digest(digest)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS tb_order_refund (
 order_id BIGINT PRIMARY KEY,
 request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 flow_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 amount BIGINT NOT NULL,
 state VARCHAR(16) NOT NULL,
 attempts INT NOT NULL,
 next_try TIMESTAMP NOT NULL,
 reason VARCHAR(64) NULL,
 UNIQUE KEY uk_request(request_id),
 KEY idx_retry(state,next_try,order_id)
) ENGINE=InnoDB;
SET @ok10 = (SELECT COUNT(*)=2 FROM information_schema.tables WHERE table_schema=DATABASE()
 AND table_name IN ('tb_order_redemption','tb_order_refund') AND engine='InnoDB')
 AND (SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type,':',is_nullable) ORDER BY ordinal_position)
 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_order_redemption')=
 'order_id:bigint:NO,digest:binary(32):NO,expires_at:timestamp:NO,shop_id:bigint unsigned:NO,operator_id:bigint unsigned:YES'
 AND (SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type,':',is_nullable) ORDER BY ordinal_position)
 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_order_refund')=
 'order_id:bigint:NO,request_id:char(36):NO,flow_id:varchar(64):NO,amount:bigint:NO,state:varchar(16):NO,attempts:int:NO,next_try:timestamp:NO,reason:varchar(64):YES'
 AND (SELECT GROUP_CONCAT(CONCAT(index_name,':',non_unique,':',column_name) ORDER BY index_name,seq_in_index)
 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_order_redemption')=
 'PRIMARY:0:order_id,uk_digest:0:digest'
 AND (SELECT GROUP_CONCAT(CONCAT(index_name,':',non_unique,':',column_name) ORDER BY index_name,seq_in_index)
 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_order_refund')=
 'idx_retry:1:state,idx_retry:1:next_try,idx_retry:1:order_id,PRIMARY:0:order_id,uk_request:0:request_id';
SET @check10 = IF(@ok10,'SELECT 1','SELECT * FROM t10_incompatible_schema');
PREPARE check10 FROM @check10;
EXECUTE check10;
DEALLOCATE PREPARE check10;
