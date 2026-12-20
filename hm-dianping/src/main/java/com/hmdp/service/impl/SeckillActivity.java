package com.hmdp.service.impl;

import com.hmdp.service.cache.CacheInvalidation;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;

@Service
public class SeckillActivity {
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final TransactionTemplate tx;
    private final CacheInvalidation invalidation;
    private final DefaultRedisScript<String> script = new DefaultRedisScript<>();

    public SeckillActivity(JdbcTemplate db, StringRedisTemplate redis, PlatformTransactionManager manager,
                           CacheInvalidation invalidation) {
        this.invalidation = invalidation;
        this.db = db;
        this.redis = redis;
        tx = new TransactionTemplate(manager);
        tx.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
        script.setLocation(new ClassPathResource("seckill.lua"));
        script.setResultType(String.class);
    }

    public static List<String> keys(long id) {
        return Arrays.asList("seckill:activity:" + id, "seckill:stock:" + id, "seckill:buyers:" + id,
                "seckill:records:" + id, "seckill:pending:" + id, "seckill:pause:" + id, "seckill:order:" + id,
                "seckill:created:" + id, "seckill:delivery:" + id);
    }

    public static List<String> userKeys(long voucher, String user) {
        List<String> keys = new ArrayList<>(keys(voucher));
        keys.add("seckill:mine:" + user);
        return keys;
    }

    public String reserve(long voucher, long user, long id) {
        return redis.execute(script, userKeys(voucher, "" + user), "reserve", "" + voucher, "" + user, "" + id);
    }

    public boolean update(String op, long voucher, long user, long id, long time, String status) {
        return "OK".equals(redis.execute(script, userKeys(voucher, "" + user), op, "" + voucher, "" + user,
                "" + id, "" + time, status));
    }

    String recover(long voucher, String... args) {
        return redis.execute(script, args.length > 2 ? userKeys(voucher, args[2]) : keys(voucher), (Object[]) args);
    }

    public void pending(long id) {
        if (db.update("UPDATE tb_seckill_voucher SET init_state='PENDING' WHERE voucher_id=? AND init_state='UNKNOWN'", id) != 1)
            throw new IllegalStateException("初始化状态写入失败");
    }

    private String[] lock(long id) {
        return db.queryForObject("SELECT v.status,s.init_state,s.begin_time,s.end_time,s.stock FROM tb_voucher v " +
                "JOIN tb_seckill_voucher s ON v.id=s.voucher_id WHERE v.id=? AND v.type=1 FOR UPDATE",
                (rs, n) -> new String[]{rs.getString(1), rs.getString(2),
                        millis(rs.getTimestamp(3).toLocalDateTime()), millis(rs.getTimestamp(4).toLocalDateTime()), rs.getString(5)}, id);
    }

    private String millis(LocalDateTime time) {
        return String.valueOf(time.atZone(ZoneId.of("Asia/Shanghai")).toInstant().toEpochMilli());
    }

    // Commit READY before allowing any reservation. READY must never recreate lost keys.
    public void initialize(long id) {
        tx.executeWithoutResult(status -> {
            String[] row = lock(id);
            if ("READY".equals(row[1])) return;
            if (!"PENDING".equals(row[1])) throw new IllegalStateException("历史活动需核对");
            transition(id, row, "stage");
            if (db.update("UPDATE tb_seckill_voucher SET init_state='READY' WHERE voucher_id=?", id) != 1)
                throw new IllegalStateException("活动状态更新失败");
            invalidateVoucher(id);
        });
        tx.executeWithoutResult(status -> {
            transition(id, lock(id), "open");
            invalidateVoucher(id);
        });
    }

    private void transition(long id, String[] row, String op) {
        if (!"1".equals(row[0]) || !("stage".equals(op) || "READY".equals(row[1])) ||
                !"OK".equals(redis.execute(script, keys(id), op, "" + id, row[2], row[3], row[4])))
            throw new IllegalStateException("活动未开放，需核对");
    }

    public void close(long id) {
        tx.executeWithoutResult(status -> {
            String[] row = lock(id);
            if (!"OK".equals(redis.execute(script, keys(id), "close", "" + id)))
                throw new IllegalStateException("停抢未确认");
            if (!"2".equals(row[0]) && db.update("UPDATE tb_voucher SET status=2 WHERE id=? AND status=1", id) != 1)
                throw new IllegalStateException("已停抢，需核对下架状态");
            invalidateVoucher(id);
        });
    }

    private void invalidateVoucher(long id) {
        long shop = db.queryForObject("SELECT shop_id FROM tb_voucher WHERE id=?", Long.class, id);
        invalidation.record(com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY, shop);
    }

    public boolean closeRegular(long id, long shop) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            if (db.update("UPDATE tb_voucher SET status=2 WHERE id=? AND shop_id=? AND status=1", id, shop)==0
                    && db.queryForObject("SELECT status FROM tb_voucher WHERE id=?", Integer.class,id)!=2) return false;
            invalidation.record(com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY, shop);
            return true;
        }));
    }

    public Map<String,Object> inspect(long id) {
        List<String> k = keys(id);
        Map<String,Object> report = new LinkedHashMap<>();
        report.put("mysql", db.queryForMap("SELECT stock,init_state FROM tb_seckill_voucher WHERE voucher_id=?", id));
        report.put("returns", db.queryForList("SELECT order_id,state,attempts,reason FROM tb_order_return WHERE voucher_id=?", id));
        report.put("orders", db.queryForList("SELECT id,user_id,CAST(status AS UNSIGNED) AS status FROM tb_voucher_order WHERE voucher_id=?", id));
        for (int i = 0; i < k.size(); i++) {
            if (i == 5 || i == 6) continue;
            String key = k.get(i);
            try {
                Object data = i == 1 ? redis.opsForValue().get(key) : (i == 4 || i == 7) ?
                        redis.opsForZSet().rangeWithScores(key,0,-1) : redis.opsForHash().entries(key);
                report.put(key, Boolean.TRUE.equals(redis.hasKey(key)) ? data : "UNKNOWN");
            } catch (org.springframework.dao.DataAccessException e) {
                report.put(key, "UNKNOWN");
            }
        }
        report.put("paused", Boolean.TRUE.equals(redis.hasKey(k.get(5))));
        if (report.containsValue("UNKNOWN")) {
            report.put("stockGap", "UNKNOWN");
        } else {
            Map<?,?> mysql = (Map<?,?>) report.get("mysql");
            try {
                report.put("stockGap", ((Number) mysql.get("stock")).longValue()
                        - Long.parseLong(report.get(k.get(1)).toString()));
            } catch (NumberFormatException invalid) {
                report.put("stockGap", "UNKNOWN");
            }
        }
        return report;
    }
}
