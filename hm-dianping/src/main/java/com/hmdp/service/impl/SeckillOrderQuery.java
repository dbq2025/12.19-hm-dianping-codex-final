package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
@RequiredArgsConstructor
public class SeckillOrderQuery {
    private final StringRedisTemplate redis;
    private final JdbcTemplate db;
    private static final int SIZE = 20;
    private static final String[] STATES = {"REVIEW", "UNPAID", "PAID", "USED", "CANCELLED", "REFUNDING", "REFUNDED"};
    private static final String SELECT = "SELECT r.order_id,r.voucher_id,r.result,o.status FROM tb_seckill_order_result r " +
            "LEFT JOIN tb_voucher_order o ON o.id=r.order_id AND o.user_id=r.user_id AND o.voucher_id=r.voucher_id " +
            "WHERE r.user_id=? ";

    @Value
    public static class Item {
        String orderId;
        String voucherId;
        String status;
        int type;
        Long payValue;
    }

    private List<Item> results(String filter, Object... params) {
        return db.query(SELECT + filter, (rs, n) -> {
            int status = rs.getInt("status");
            String state = "REVIEW";
            if ("TERMINATED".equals(rs.getString("result"))) {
                if (rs.getObject("status") == null) state = "FAILED";
            } else if ("CREATED".equals(rs.getString("result")) && status > 0 && status < STATES.length) {
                state = STATES[status];
            }
            return new Item(rs.getString("order_id"), rs.getString("voucher_id"), state,1,null);
        }, params);
    }

    // The locator alone never proves ownership. Read Redis before SQL so a concurrent
    // completion/removal is covered by the subsequent committed result.
    private Item pending(long user, String id, String voucher) {
        if (voucher == null) return null;
        Object record = redis.opsForHash().get("seckill:records:" + voucher, id);
        String prefix = user + ":" + voucher + ":";
        if (record == null || !record.toString().startsWith(prefix)) return null;
        Double score = redis.opsForZSet().score("seckill:pending:" + voucher, id);
        boolean waiting = score != null && (prefix + score.longValue()).equals(record)
                && id.equals(redis.opsForHash().get("seckill:buyers:" + voucher, "" + user))
                && redis.opsForHash().hasKey("seckill:delivery:" + voucher, id)
                && !redis.opsForHash().hasKey("seckill:delivery:" + voucher, id + ":review");
        return new Item(id, voucher, waiting ? "PROCESSING" : "REVIEW",1,null);
    }

    private List<Item> regular(String filter, Object... params) {
        return db.query("SELECT o.id,o.voucher_id,o.status,o.pay_value FROM tb_voucher_order o "+
                "JOIN tb_voucher v ON v.id=o.voucher_id AND v.type=0 WHERE o.user_id=? "+filter,
                (rs,n) -> {
                    int status = rs.getInt(3);
                    return new Item(rs.getString(1),rs.getString(2),
                            status>0 && status<STATES.length ? STATES[status] : "REVIEW",
                            0,rs.getObject(4)==null ? null : rs.getLong(4));
                },params);
    }

    public Result detail(long user, long id) {
        List<Item> normal = regular("AND o.id=?",user,id);
        if (!normal.isEmpty()) return Result.ok(normal.get(0));
        String voucher = redis.<String,String>opsForHash().get("seckill:mine:" + user, "" + id);
        Item item = pending(user, "" + id, voucher);
        List<Item> rows = results("AND r.order_id=?", user, id);
        if (!rows.isEmpty()) return Result.ok(rows.get(0));
        return item == null ? Result.fail("订单不可见") : Result.ok(item);
    }

    public Result mine(long user, Long before) {
        NavigableMap<Long,Item> merged = new TreeMap<>(Comparator.reverseOrder());
        redis.<String,String>opsForHash().entries("seckill:mine:" + user).forEach((id, voucher) -> {
            long key = Long.parseLong(id);
            if (before != null && key >= before) return;
            Item item = pending(user, id, voucher);
            if (item != null) merged.put(key, item);
        });
        List<Item> rows = results("AND r.order_id<=? ORDER BY r.order_id DESC LIMIT ?",
                user, before == null ? Long.MAX_VALUE : before - 1, SIZE + 1);
        rows.addAll(regular("AND o.id<=? ORDER BY o.id DESC LIMIT ?",user,
                before==null ? Long.MAX_VALUE : before-1,SIZE+1));
        for (Item row : rows) merged.put(Long.valueOf(row.orderId), row);
        List<Item> page = new ArrayList<>(merged.values());
        Map<String,Object> data = new LinkedHashMap<>();
        if (page.size() > SIZE) {
            page = page.subList(0, SIZE);
            data.put("next", page.get(SIZE - 1).orderId);
        }
        data.put("items", page);
        return Result.ok(data);
    }
}
