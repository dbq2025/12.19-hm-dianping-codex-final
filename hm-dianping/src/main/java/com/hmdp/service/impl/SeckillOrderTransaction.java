package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService.Creation;
import com.hmdp.service.IVoucherOrderService.OrderRejected;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import static com.hmdp.service.IVoucherOrderService.Rejection.*;

/** Only this bean writes seckill orders. The caller resolves duplicate keys after rollback. */
@Slf4j
@Service
@RequiredArgsConstructor
public class SeckillOrderTransaction {
    private final JdbcTemplate db;
    @org.springframework.beans.factory.annotation.Value("${hmdp.payment.seconds:900}")
    private int paymentSeconds;

    @Transactional(rollbackFor = Exception.class)
    public Creation create(VoucherOrder order) {
        if (order == null || invalid(order.getId()) || invalid(order.getUserId()) || invalid(order.getVoucherId())) {
            throw new IllegalArgumentException("Missing or invalid order identity");
        }
        Long id = order.getId();
        Long user = order.getUserId();
        Long voucher = order.getVoucherId();
        if (alreadyCreated(order)) {
            return Creation.REPLAY;
        }
        if (db.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher s JOIN tb_voucher v ON v.id=s.voucher_id " +
                "WHERE v.type=1 AND v.pay_value BETWEEN 1 AND v.actual_value AND v.actual_value<=99999999 AND s.voucher_id=?", Integer.class, voucher) != 1) {
            throw new OrderRejected(INVALID_ACTIVITY, id);
        }
        requireOne(db.update("INSERT INTO tb_seckill_order_result(order_id,user_id,voucher_id,result) " +
                "VALUES(?,?,?,'CREATED')", id, user, voucher));
        int changed = db.update("UPDATE tb_seckill_voucher SET stock=stock-1 WHERE voucher_id=? AND stock>0", voucher);
        if (changed == 0) {
            throw new OrderRejected(NO_STOCK, id);
        }
        requireOne(changed);
        requireOne(db.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,status,pay_value,pay_deadline) " +
                "SELECT ?,?,?,1,pay_value,TIMESTAMPADD(SECOND,?,NOW()) FROM tb_voucher " +
                "WHERE id=? AND pay_value BETWEEN 1 AND actual_value AND actual_value<=99999999",
                id, user, voucher, paymentSeconds, voucher));
        return Creation.CREATED;
    }

    @Transactional(propagation = org.springframework.transaction.annotation.Propagation.REQUIRES_NEW)
    public void terminate(VoucherOrder order, String reason) {
        if (!alreadyCreated(order)) {
            requireOne(db.update("INSERT INTO tb_seckill_order_result(order_id,user_id,voucher_id,result,reason) " +
                    "VALUES(?,?,?,'TERMINATED',?)",order.getId(),order.getUserId(),order.getVoucherId(),reason));
        }
    }

    // One statement gives both sides of the comparison the same snapshot, even outside a transaction.
    public boolean alreadyCreated(VoucherOrder order) {
        Long id = order.getId();
        return db.queryForObject("SELECT r.result,r.user_id,r.voucher_id,o.id,o.user_id,o.voucher_id " +
                "FROM (SELECT ? AS requested_id) q " +
                "LEFT JOIN tb_seckill_order_result r ON r.order_id=q.requested_id " +
                "LEFT JOIN tb_voucher_order o ON o.id=q.requested_id", (rs, row) -> {
            String result = rs.getString(1);
            boolean hasOrder = rs.getObject(4) != null;
            if (result == null && !hasOrder) {
                return false;
            }
            if (result == null || rs.getLong(2) != order.getUserId() || rs.getLong(3) != order.getVoucherId()
                    || hasOrder && (rs.getLong(5) != order.getUserId() || rs.getLong(6) != order.getVoucherId())
                    || hasOrder != "CREATED".equals(result)) {
                log.warn("Seckill order identity or state conflict, orderId={}", id);
                throw new OrderRejected(CONFLICT, id);
            }
            if (!hasOrder) {
                throw new OrderRejected(TERMINATED, id);
            }
            return true;
        }, id);
    }

    public boolean hasQualification(VoucherOrder order) {
        return db.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result " +
                "WHERE voucher_id=? AND qualified_user=? AND order_id<>?", Integer.class,
                order.getVoucherId(), order.getUserId(), order.getId()) == 1;
    }

    private static boolean invalid(Long value) {
        return value == null || value <= 0;
    }

    private static void requireOne(int rows) {
        if (rows != 1) {
            throw new IllegalStateException("Expected one affected row, got " + rows);
        }
    }
}
