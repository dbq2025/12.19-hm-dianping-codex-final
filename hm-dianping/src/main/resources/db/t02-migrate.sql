-- Requires successful t02-precheck.sql in this session. DDL commits independently.
INSERT INTO t02_guard SELECT EXISTS(SELECT 1 FROM t02_issues)=0;
CREATE TABLE IF NOT EXISTS tb_seckill_order_result (
    order_id BIGINT NOT NULL PRIMARY KEY,
    user_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    result ENUM('CREATED','TERMINATED') NOT NULL,
    reason VARCHAR(128),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    qualified_user BIGINT UNSIGNED GENERATED ALWAYS AS
        (CASE WHEN result='CREATED' THEN user_id ELSE NULL END) STORED,
    UNIQUE KEY uk_seckill_buyer (voucher_id,qualified_user)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Refuse incompatible existing tables, including missing or non-unique indexes.
INSERT INTO t02_guard
SELECT (SELECT engine FROM information_schema.tables
        WHERE table_schema=DATABASE() AND table_name='tb_seckill_order_result')='InnoDB'
 AND (SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type,':',is_nullable) ORDER BY ordinal_position)
      FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_seckill_order_result')
     = 'order_id:bigint:NO,user_id:bigint unsigned:NO,voucher_id:bigint unsigned:NO,result:enum(''CREATED'',''TERMINATED''):NO,reason:varchar(128):YES,created_at:timestamp:NO,qualified_user:bigint unsigned:YES'
 -- MySQL escapes quotes and renders the literal with a session-dependent charset introducer.
 AND (SELECT REGEXP_REPLACE(REPLACE(REPLACE(REPLACE(generation_expression,'`',''),' ',''),CHAR(92 USING utf8mb4),''),
                            '_[a-zA-Z0-9]+''','''')
      FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tb_seckill_order_result'
      AND column_name='qualified_user' AND extra='STORED GENERATED')
     = '(casewhen(result=''CREATED'')thenuser_idelseNULLend)'
 AND (SELECT GROUP_CONCAT(CONCAT(index_name,':',column_name) ORDER BY index_name,seq_in_index)
      FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_seckill_order_result'
      AND non_unique=0)='PRIMARY:order_id,uk_seckill_buyer:voucher_id,uk_seckill_buyer:qualified_user'
 AS valid_result_schema;

-- A successful result needs an identical order. Termination and creation are mutually exclusive.
INSERT INTO t02_guard
SELECT COUNT(*)=0 AS valid_result_ownership FROM tb_seckill_order_result r
LEFT JOIN tb_voucher_order o ON o.id=r.order_id
LEFT JOIN tb_voucher v ON v.id=r.voucher_id
LEFT JOIN tb_seckill_voucher s ON s.voucher_id=r.voucher_id
WHERE v.id IS NULL OR v.type<>1 OR s.voucher_id IS NULL
   OR (r.result='CREATED' AND (o.id IS NULL OR o.user_id<>r.user_id OR o.voucher_id<>r.voucher_id))
   OR (r.result='TERMINATED' AND o.id IS NOT NULL);

INSERT INTO tb_seckill_order_result(order_id,user_id,voucher_id,result,created_at)
SELECT o.id,o.user_id,o.voucher_id,'CREATED',o.create_time
FROM tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id AND v.type=1
LEFT JOIN tb_seckill_order_result r ON r.order_id=o.id
WHERE r.order_id IS NULL;

INSERT INTO t02_guard
SELECT COUNT(*)=0 FROM tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id AND v.type=1
LEFT JOIN tb_seckill_order_result r ON r.order_id=o.id AND r.user_id=o.user_id
    AND r.voucher_id=o.voucher_id AND r.result='CREATED'
WHERE r.order_id IS NULL;
DROP TEMPORARY TABLE t02_guard;
DROP TEMPORARY TABLE t02_issues;
