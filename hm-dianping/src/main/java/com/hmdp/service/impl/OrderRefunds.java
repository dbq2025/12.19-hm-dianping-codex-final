package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrderRefunds {
    private final JdbcTemplate db;

    @Transactional
    public Result apply(long id,long user) {
        int status=CouponService.lockOrder(db,id,user);
        if (status==0) return Result.fail("订单不可见");
        if (status==2) {
            int changed=db.update("UPDATE tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id " +
                    "SET o.status=5 WHERE o.id=? AND o.status=2 AND "+CouponService.VALID,id);
            if (changed!=1) return Result.fail("订单不可退款");
            db.update("INSERT INTO tb_order_refund(order_id,request_id,flow_id,amount,state,attempts,next_try) " +
                    "SELECT o.id,?,"+CouponService.FLOW+",o.pay_value,'PENDING',0,NOW() FROM tb_voucher_order o WHERE o.id=?",
                    UUID.randomUUID().toString(),id);
        } else if (status!=5 && status!=6) return Result.fail("仅已支付未核销订单可退款");
        return Result.ok(db.queryForMap("SELECT request_id AS requestId,state FROM tb_order_refund WHERE order_id=?",id));
    }

    @Value
    public static class Receipt {
        long order;
        String request;
        String flow;
        long amount;
    }

    public List<Receipt> due() {
        return db.query("SELECT order_id,request_id,flow_id,amount FROM tb_order_refund " +
                "WHERE state='PENDING' AND next_try<=NOW() ORDER BY next_try,order_id LIMIT 100",
                (rs,n)->new Receipt(rs.getLong(1),rs.getString(2),rs.getString(3),rs.getLong(4)));
    }

    // Internal simulation only. No external charge or refund happens outside this transaction.
    @Transactional
    public void complete(Receipt receipt,boolean success) {
        long id=receipt.order;
        Integer status=db.query("SELECT status FROM tb_voucher_order WHERE id=? FOR UPDATE",
                rs->{return rs.next()?rs.getInt(1):null;},id);
        if (status==null || status!=5) {
            db.update("UPDATE tb_order_refund SET state='REVIEW',reason='MISMATCH' " +
                    "WHERE order_id=? AND state='PENDING'",id);
            return;
        }
        List<Receipt> rows=db.query("SELECT request_id,flow_id,amount FROM tb_order_refund " +
                        "WHERE order_id=? AND state='PENDING' FOR UPDATE",
                (rs,n)->new Receipt(id,rs.getString(1),rs.getString(2),rs.getLong(3)),id);
        if (rows.isEmpty()) return;
        if (!receipt.equals(rows.get(0)) || db.queryForList("SELECT p.flow_id FROM tb_mock_payment p " +
                "JOIN tb_voucher_order o ON o.id=p.order_id WHERE p.order_id=? AND p.flow_id=? " +
                "AND p.amount=? AND p.amount=o.pay_value AND p.state='PAID' FOR UPDATE",
                String.class,id,receipt.flow,receipt.amount).isEmpty()) {
            db.update("UPDATE tb_order_refund SET state='REVIEW',reason='MISMATCH' WHERE order_id=?",id);
            return;
        }
        if (!success) {
            failed(receipt);
            return;
        }
        if (db.update("UPDATE tb_voucher_order SET status=6,refund_time=NOW() WHERE id=? AND status=5",id)!=1 ||
                db.update("UPDATE tb_order_refund SET state='SUCCESS',attempts=attempts+1,reason=NULL " +
                        "WHERE order_id=? AND state='PENDING'",id)!=1)
            throw new IllegalStateException("Refund conflict");
    }

    public void failed(Receipt receipt) {
        db.update("UPDATE tb_order_refund SET state=IF(attempts>=7,'REVIEW','PENDING')," +
                "next_try=TIMESTAMPADD(SECOND,CAST(POW(2,attempts) AS SIGNED),NOW())," +
                "attempts=attempts+1,reason='RETRY' WHERE order_id=? AND request_id=? " +
                "AND state='PENDING' AND next_try<=NOW()",receipt.order,receipt.request);
    }

    public boolean retryReviewed(long id) {
        return db.update("UPDATE tb_order_refund SET state='PENDING',attempts=0,next_try=NOW(),reason=NULL " +
                "WHERE order_id=? AND state='REVIEW' AND reason='RETRY'",id)==1;
    }
}
