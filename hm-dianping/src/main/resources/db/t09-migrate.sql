-- Apply after T08 with old writers stopped. No inferred deadlines on historical rows.
SET @base09 = (SELECT COUNT(*)=2 FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='tb_voucher_order' AND ((column_name='pay_value' AND column_type='bigint unsigned')
 OR column_name='regular_request_id'));
SET @ddl09 = IF(@base09,IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='tb_voucher_order' AND column_name IN ('pay_deadline','close_time','close_reason')),
 'SELECT 1','ALTER TABLE tb_voucher_order ADD pay_deadline TIMESTAMP NULL,
 ADD close_time TIMESTAMP NULL, ADD close_reason VARCHAR(12) NULL,
 ADD KEY idx_expiry(status,pay_deadline,id)'),'SELECT * FROM t09_requires_t08');
PREPARE upgrade09 FROM @ddl09;
EXECUTE upgrade09;
DEALLOCATE PREPARE upgrade09;
CREATE TABLE IF NOT EXISTS tb_order_return (
 order_id BIGINT PRIMARY KEY, voucher_id BIGINT UNSIGNED NOT NULL, user_id BIGINT UNSIGNED NOT NULL,
 state VARCHAR(16) NOT NULL DEFAULT 'PENDING', attempts INT NOT NULL DEFAULT 0,
 next_try TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, reason VARCHAR(64),
 KEY idx_returns(state,next_try,order_id), KEY idx_return_voucher(voucher_id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS tb_mock_payment (
 flow_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 order_id BIGINT NOT NULL, amount BIGINT NOT NULL, state VARCHAR(16) NOT NULL,
 created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
 updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
 KEY idx_flow(order_id,state), KEY idx_reconcile(state,created_at)
) ENGINE=InnoDB;
SET @ok09 = (SELECT COUNT(*)=3 FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='tb_voucher_order' AND is_nullable='YES' AND
 ((column_name IN ('pay_deadline','close_time') AND column_type='timestamp')
 OR (column_name='close_reason' AND column_type='varchar(12)')))
 AND (SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics
 WHERE table_schema=DATABASE() AND table_name='tb_voucher_order' AND index_name='idx_expiry')='status,pay_deadline,id'
 AND (SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type,':',column_key='PRI') ORDER BY ordinal_position)
 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_order_return')=
 'order_id:bigint:1,voucher_id:bigint unsigned:0,user_id:bigint unsigned:0,state:varchar(16):0,attempts:int:0,next_try:timestamp:0,reason:varchar(64):0'
 AND (SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type,':',column_key='PRI') ORDER BY ordinal_position)
 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_mock_payment')=
 'flow_id:varchar(64):1,order_id:bigint:0,amount:bigint:0,state:varchar(16):0,created_at:timestamp:0,updated_at:timestamp:0';
SET @check09 = IF(@ok09,'SELECT 1','SELECT * FROM t09_incompatible_schema');
PREPARE check09 FROM @check09;
EXECUTE check09;
DEALLOCATE PREPARE check09;
