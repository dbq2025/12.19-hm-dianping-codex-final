package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.utils.RedisIdWorker;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
@RequiredArgsConstructor
public class RegularOrders {
    private final JdbcTemplate db;
    @org.springframework.beans.factory.annotation.Value("${hmdp.payment.seconds:900}")
    private int paymentSeconds;
    private final RedisIdWorker ids;
    private final TransactionTemplate tx;

    private Result previous(long user, long voucher, String request) {
        return db.query("SELECT id,voucher_id FROM tb_voucher_order WHERE user_id=? AND regular_request_id=?",
                rs -> {
                    if (!rs.next()) return null;
                    return rs.getLong(2)==voucher ? Result.ok(rs.getString(1)) : Result.fail("请求号已用于其他券");
                }, user, request);
    }

    public Result buy(long user, long voucher, String request) {
        if (request==null || !request.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"))
            return Result.fail("请求号无效");
        Result old = previous(user,voucher,request);
        if (old!=null) return old;
        long id = ids.nextId("order");
        try {
            Boolean created = tx.execute(status -> {
                Long price = db.query("SELECT pay_value FROM tb_voucher WHERE id=? AND type=0 AND status=1 "+
                        "AND pay_value BETWEEN 1 AND actual_value AND actual_value<=99999999 FOR UPDATE",
                        rs -> { return rs.next() ? rs.getLong(1) : null; }, voucher);
                if (price==null) return false;
                db.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,status,regular_request_id,pay_value,pay_deadline) "+
                        "VALUES(?,?,?,1,?,?,TIMESTAMPADD(SECOND,?,NOW()))", id,user,voucher,request,price,paymentSeconds);
                return true;
            });
            if (Boolean.TRUE.equals(created)) return Result.ok(String.valueOf(id));
        } catch (DuplicateKeyException collision) {
            // Read after rollback so a concurrent commit is visible.
            old = previous(user,voucher,request);
            if (old==null) throw collision;
            return old;
        }
        old = previous(user,voucher,request);
        return old==null ? Result.fail("普通券不可购买") : old;
    }
}
