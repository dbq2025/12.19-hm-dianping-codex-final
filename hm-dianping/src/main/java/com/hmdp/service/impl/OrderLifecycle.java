package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import lombok.RequiredArgsConstructor;
import lombok.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class OrderLifecycle {
    private final JdbcTemplate db;

    @Value
    private static class Row {
        long voucher;
        int type;
        int status;
        long price;
        boolean historical;
        boolean valid;
    }

    private Row lock(long id, long user) {
        return db.query("SELECT voucher_id,status,pay_value,pay_deadline,regular_request_id," +
                " (SELECT type+0 FROM tb_voucher WHERE id=o.voucher_id) kind," +
                " EXISTS(SELECT 1 FROM tb_seckill_order_result r WHERE r.order_id=o.id AND r.user_id=o.user_id " +
                " AND r.voucher_id=o.voucher_id AND r.result='CREATED') created " +
                " FROM tb_voucher_order o WHERE id=? AND user_id=? FOR UPDATE", rs -> {
            if (!rs.next()) return null;
            int kind = rs.getInt("kind");
            boolean valid = !rs.wasNull() && (kind == 0 ? rs.getString("regular_request_id")!=null && !rs.getBoolean("created") :
                    kind == 1 && rs.getString("regular_request_id")==null && rs.getBoolean("created"));
            return new Row(rs.getLong(1),kind,rs.getInt(2),rs.getLong(3),rs.getObject(4)==null,valid);
        },id,user);
    }

    @Transactional
    public Result act(long id, long user, boolean pay) {
        Row row = lock(id,user);
        if (row == null) return Result.fail("订单不可见");
        if (row.historical) return Result.fail("历史订单仅供查看");
        if (!row.valid) return Result.fail("订单待核查");
        if (row.status == 2 && pay) return Result.ok("PAID");
        if (row.status == 4 && !pay) return Result.ok("CANCELLED");
        if (row.status != 1) return Result.fail("订单状态已变化");
        if (!pay) {
            close(id,user,row,false);
            return Result.ok("CANCELLED");
        }
        if (row.price < 1 || row.price > 99999999) return Result.fail("金额待核查");
        if (!paid(id,user)) {
            close(id,user,row,true);
            return Result.fail("已超过支付期限");
        }
        flow("mock-"+id,id,row.price,"PAID");
        return Result.ok("PAID");
    }

    // NOW() is evaluated at statement start. Issue this statement only after acquiring the row lock.
    private boolean paid(long id,long user) {
        return db.update("UPDATE tb_voucher_order SET status=2,pay_time=NOW(),pay_type=0 " +
                "WHERE id=? AND user_id=? AND status=1 AND pay_deadline>NOW()",id,user)==1;
    }

    @Transactional
    public void expire(long id,long user) {
        Row row=lock(id,user);
        if (row!=null && row.status==1 && !row.historical) close(id,user,row,true);
    }

    private void close(long id,long user,Row row,boolean dueOnly) {
        if (!row.valid) throw new IllegalStateException("Order identity mismatch "+id);
        int changed=db.update("UPDATE tb_voucher_order SET status=4,close_time=NOW()," +
                "close_reason=IF(pay_deadline<=NOW(),'TIMEOUT','USER') " +
                "WHERE id=? AND user_id=? AND status=1 AND pay_deadline IS NOT NULL"+
                (dueOnly ? " AND pay_deadline<=NOW()" : ""),id,user);
        if (changed==0 || row.type==0) return;
        if (db.update("UPDATE tb_seckill_voucher SET stock=stock+1 WHERE voucher_id=?",row.voucher)!=1)
            throw new IllegalStateException("Missing stock "+id);
        db.update("INSERT INTO tb_order_return(order_id,voucher_id,user_id) VALUES(?,?,?)",id,row.voucher,user);
    }

    private void flow(String flow,long id,long price,String state) {
        db.update("INSERT INTO tb_mock_payment(flow_id,order_id,amount,state) VALUES(?,?,?,?)",flow,id,price,state);
    }

    // Internal simulated successful charge only. No public callback or client-supplied amount.
    @Transactional
    public void notified(String flow,long id,long user,long amount) {
        Row row=lock(id,user);
        Boolean match=db.query("SELECT order_id,amount FROM tb_mock_payment WHERE flow_id=? FOR UPDATE",
                rs -> {
                    if (!rs.next()) return null;
                    return row!=null && rs.getLong(1)==id && rs.getLong(2)==amount;
                },flow);
        if (match!=null) {
            if (!match) db.update("UPDATE tb_mock_payment SET state='REVIEW' WHERE flow_id=?",flow);
            return;
        }
        String state="REVIEW";
        if (row!=null && row.valid && !row.historical && amount==row.price && amount>0 && amount<=99999999) {
            if (row.status==1 && paid(id,user)) state="PAID";
            else {
                if (row.status==1) close(id,user,row,true);
                state="REFUND_PENDING";
            }
        }
        flow(flow,id,amount,state);
    }
}
