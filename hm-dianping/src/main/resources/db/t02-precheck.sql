-- MySQL 8.0.34. Stop writers first. Run both scripts in one session, stop on any error.
DROP TEMPORARY TABLE IF EXISTS t02_guard;
DROP TEMPORARY TABLE IF EXISTS t02_issues;
CREATE TEMPORARY TABLE t02_issues AS
SELECT MIN(o.id) AS sample_order, 'INVALID_ACTIVITY' AS issue
FROM tb_voucher_order o
LEFT JOIN tb_voucher v ON v.id=o.voucher_id
LEFT JOIN tb_seckill_voucher s ON s.voucher_id=o.voucher_id
WHERE v.id IS NULL OR v.type NOT IN (0,1)
   OR (v.type=1 AND s.voucher_id IS NULL) OR (v.type=0 AND s.voucher_id IS NOT NULL)
GROUP BY o.voucher_id
UNION ALL
SELECT MIN(o.id), 'DUPLICATE_BUYER'
FROM tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id AND v.type=1
GROUP BY o.user_id,o.voucher_id HAVING COUNT(*)>1;

SELECT sample_order,issue FROM t02_issues;
CREATE TEMPORARY TABLE t02_guard (ok INT NOT NULL CHECK (ok=1));
INSERT INTO t02_guard SELECT COUNT(*)=0 AS valid_order_history FROM t02_issues;
