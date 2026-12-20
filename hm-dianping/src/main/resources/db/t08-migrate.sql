-- For existing databases inspect and back up orders first. Reject partial upgrades.
SET @cols = (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='tb_voucher_order' AND column_name IN ('regular_request_id','pay_value'));
SET @ddl = IF(@cols=0,'ALTER TABLE tb_voucher_order
 ADD regular_request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
 ADD pay_value BIGINT UNSIGNED NULL,
 ADD UNIQUE KEY uk_regular_request(user_id,regular_request_id),
 ADD KEY idx_user_order(user_id,id)','SELECT 1');
PREPARE upgrade_order FROM @ddl;
EXECUTE upgrade_order;
DEALLOCATE PREPARE upgrade_order;
SET @valid = (SELECT COUNT(*)=2 FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='tb_voucher_order' AND is_nullable='YES'
 AND ((column_name='regular_request_id' AND column_type='char(36)' AND collation_name='ascii_bin')
 OR (column_name='pay_value' AND column_type='bigint unsigned')))
 AND (SELECT GROUP_CONCAT(CONCAT(index_name,non_unique,column_name) ORDER BY index_name,seq_in_index)
 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_voucher_order'
 AND index_name IN ('uk_regular_request','idx_user_order')) =
 'idx_user_order1user_id,idx_user_order1id,uk_regular_request0user_id,uk_regular_request0regular_request_id';
SET @check_sql = IF(@valid,'SELECT 1','SELECT * FROM t08_incompatible_order_schema');
PREPARE check_order FROM @check_sql;
EXECUTE check_order;
DEALLOCATE PREPARE check_order;
