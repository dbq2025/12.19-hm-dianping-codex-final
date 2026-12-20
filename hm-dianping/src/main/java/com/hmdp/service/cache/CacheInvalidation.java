package com.hmdp.service.cache;

import com.hmdp.utils.CacheClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.List;

import static com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY;

@Slf4j
@Service
public class CacheInvalidation {
    private final JdbcTemplate db;
    private final CacheClient cache;
    private final VoucherListCacheService vouchers;
    private final TransactionTemplate independent;

    public CacheInvalidation(JdbcTemplate db, CacheClient cache, VoucherListCacheService vouchers,
                             PlatformTransactionManager manager) {
        this.db = db;
        this.cache = cache;
        this.vouchers = vouchers;
        independent = new TransactionTemplate(manager);
        independent.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
    }

    public void record(String prefix, long shop) {
        if (!TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("缓存失效任务必须与写入同事务");
        KeyHolder key = new GeneratedKeyHolder();
        db.update(connection -> {
            PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO tb_cache_invalidation(cache_prefix,shop_id,next_attempt) VALUES (?,?,DATE_ADD(NOW(3),INTERVAL 1 SECOND))",
                    Statement.RETURN_GENERATED_KEYS);
            statement.setString(1, prefix);
            statement.setLong(2, shop);
            return statement;
        }, key);
        long id = key.getKey().longValue();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() { attempt(id, prefix, shop, 0); }
        });
    }

    private void attempt(long id, String prefix, long shop, int attempts) {
        try {
            cache.invalidate(prefix + shop);
            if (CACHE_VOUCHER_LIST_KEY.equals(prefix)) vouchers.invalidateLocal(shop);
            independent.executeWithoutResult(status -> db.update("DELETE FROM tb_cache_invalidation WHERE id=?", id));
        } catch (RuntimeException failure) {
            log.warn("缓存失效待重试 id={} attempts={} error={}", id, attempts, failure.getClass().getSimpleName());
            try {
                independent.executeWithoutResult(status -> db.update(
                        "UPDATE tb_cache_invalidation SET attempts=attempts+1,next_attempt=DATE_ADD(NOW(3),INTERVAL ? SECOND) WHERE id=? AND attempts=?",
                        Math.min(30, 1 << Math.min(attempts, 5)), id, attempts));
            } catch (RuntimeException retryFailure) {
                log.warn("缓存失效重试时间更新失败 id={}", id);
            }
        }
    }

    @Scheduled(fixedDelayString = "${hmdp.cache.invalidation.interval:1000}")
    public void retry() {
        List<Object[]> tasks = db.query("SELECT id,cache_prefix,shop_id,attempts FROM tb_cache_invalidation " +
                "WHERE next_attempt<=NOW(3) ORDER BY next_attempt,id LIMIT 50",
                (rs, n) -> new Object[]{rs.getLong(1),rs.getString(2),rs.getLong(3),rs.getInt(4)});
        for (Object[] task : tasks) attempt((long) task[0], (String) task[1], (long) task[2], (int) task[3]);
    }
}
