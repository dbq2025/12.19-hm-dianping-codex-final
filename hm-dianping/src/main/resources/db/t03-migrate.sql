-- Run on one connection. Legacy timestamp defaults require a session-only exception.
SET @t03_mode = @@SESSION.sql_mode;
SET SESSION sql_mode = REPLACE(@t03_mode, 'NO_ZERO_DATE', '');
SET @t03_sql = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema=DATABASE() AND table_name='tb_seckill_voucher' AND column_name='init_state'),
    'SELECT 1', 'ALTER TABLE tb_seckill_voucher ADD COLUMN init_state VARCHAR(12) NOT NULL DEFAULT ''UNKNOWN''');
PREPARE t03 FROM @t03_sql;
EXECUTE t03;
DEALLOCATE PREPARE t03;
SET SESSION sql_mode = @t03_mode;
