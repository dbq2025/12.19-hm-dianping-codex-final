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
    private static final String INFO = " LEFT JOIN tb_shop s ON s.id=v.shop_id " +
            "LEFT JOIN tb_order_refund f ON f.order_id=o.id ";
    private static final String PAYMENT = ",o.pay_value,UNIX_TIMESTAMP(o.pay_deadline) deadline,UNIX_TIMESTAMP() server_now,"+
            "v.title,s.name shop,UNIX_TIMESTAMP("+CouponService.END+") valid_until,UNIX_TIMESTAMP(o.use_time) used_at," +
            "f.state refund_state, (o.status=2 AND "+CouponService.VALID+") refundable,"+
            "("+CouponService.ACTIVE+") active, (SELECT p.state FROM tb_mock_payment p WHERE p.order_id=o.id AND p.state<>'PAID' " +
            "ORDER BY FIELD(p.state,'REVIEW','REFUND_PENDING','REFUNDED') LIMIT 1) reconciliation ";
    private static final String SELECT = "SELECT r.order_id,r.voucher_id,r.result,o.status"+PAYMENT+"FROM tb_seckill_order_result r " +
            "LEFT JOIN tb_voucher_order o ON o.id=r.order_id AND o.user_id=r.user_id AND o.voucher_id=r.voucher_id " +
            "LEFT JOIN tb_voucher v ON v.id=o.voucher_id "+INFO+"WHERE r.user_id=? ";

    @Value
    public static class Item {
        String orderId;
        String voucherId;
        String status;
        int type;
        Long payValue;
        Long deadline;
        long serverNow;
        String reconciliation;
        String title;
        String shop;
        Long validUntil;
        Long usedAt;
        String refundState;
        boolean refundable;
        boolean redeemable;

        public boolean isActionable() {
            return "UNPAID".equals(status) && deadline!=null && deadline>serverNow && payValue!=null
                    && payValue>0 && payValue<=99999999;
        }
    }

    private Item item(java.sql.ResultSet rs,String state,int type) throws java.sql.SQLException {
        return new Item(rs.getString(1),rs.getString(2),state,type,
                rs.getObject("pay_value")==null?null:rs.getLong("pay_value"),
                rs.getObject("deadline")==null?null:rs.getLong("deadline"),
                rs.getLong("server_now"),rs.getString("reconciliation"),rs.getString("title"),rs.getString("shop"),
                rs.getObject("valid_until")==null?null:rs.getLong("valid_until"),
                rs.getObject("used_at")==null?null:rs.getLong("used_at"),rs.getString("refund_state"),
                rs.getBoolean("refundable"),rs.getBoolean("refundable") && rs.getBoolean("active"));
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
            return item(rs,state,1);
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
        return new Item(id, voucher, waiting ? "PROCESSING" : "REVIEW",1,null,null,0,null,null,null,null,null,null,false,false);
    }

    private List<Item> regular(String filter, Object... params) {
        return db.query("SELECT o.id,o.voucher_id,o.status"+PAYMENT+"FROM tb_voucher_order o "+
                "JOIN tb_voucher v ON v.id=o.voucher_id AND v.type=0 "+INFO+"WHERE o.user_id=? "+filter,
                (rs,n) -> {
                    int status = rs.getInt(3);
                    return item(rs,status>0 && status<STATES.length ? STATES[status] : "REVIEW",
                            0);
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
        return page(page);
    }

    public Result usable(long user,Long before) {
        return page(db.query("SELECT o.id,o.voucher_id,v.type+0"+PAYMENT+"FROM tb_voucher_order o " +
                        "JOIN tb_voucher v ON v.id=o.voucher_id "+INFO+
                        "WHERE o.user_id=? AND o.status=2 AND o.id<=? AND "+CouponService.ACTIVE+
                        " AND "+CouponService.VALID+" ORDER BY o.id DESC LIMIT ?",
                (rs,n)->item(rs,"PAID",rs.getInt(3)),user,before==null?Long.MAX_VALUE:before-1,SIZE+1));
    }

    private Result page(List<Item> page) {
        Map<String,Object> data = new LinkedHashMap<>();
        if (page.size() > SIZE) {
            page = page.subList(0, SIZE);
            data.put("next", page.get(SIZE - 1).orderId);
        }
        data.put("items", page);
        return Result.ok(data);
    }
}
