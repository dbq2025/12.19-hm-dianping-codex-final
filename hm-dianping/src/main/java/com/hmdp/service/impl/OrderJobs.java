package com.hmdp.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderJobs {
    private final JdbcTemplate db;
    private final OrderLifecycle lifecycle;
    private final OrderRefunds afterSales;
    private final SeckillActivity activity;
    private final StringRedisTemplate redis;
    @Value("${hmdp.payment.jobs:true}") private boolean enabled;

    @Scheduled(fixedDelayString="${hmdp.payment.interval:5000}")
    public void tick() {
        if (!enabled) return;
        expire();
        sync();
        refunds();
        processRefunds();
    }

    public void processRefunds() {
        for (OrderRefunds.Receipt receipt:afterSales.due()) {
            try {
                afterSales.complete(receipt,true);
            } catch (RuntimeException e) {
                log.warn("Refund pending order={}",receipt.getOrder(),e);
                try { afterSales.failed(receipt); }
                catch (RuntimeException retry) { log.warn("Refund retry unavailable",retry); }
            }
        }
    }

    public void expire() {
        long time=0, id=0;
        for (;;) {
            List<long[]> page=db.query("SELECT id,user_id,UNIX_TIMESTAMP(pay_deadline) FROM tb_voucher_order " +
                    "WHERE status=1 AND pay_deadline<=NOW() AND (pay_deadline>FROM_UNIXTIME(?) OR " +
                    "(pay_deadline=FROM_UNIXTIME(?) AND id>?)) ORDER BY pay_deadline,id LIMIT 100",
                    (rs,n)->new long[]{rs.getLong(1),rs.getLong(2),rs.getLong(3)},time,time,id);
            for (long[] row:page) {
                id=row[0];
                time=row[2];
                try { lifecycle.expire(id,row[1]); }
                catch (RuntimeException e) { log.warn("Expiration failed order={}",id,e); }
            }
            if (page.size()<100) return;
        }
    }

    public void sync() {
        for (Long id:db.queryForList("SELECT order_id FROM tb_order_return WHERE state='PENDING' " +
                "AND next_try<=NOW() ORDER BY next_try,order_id LIMIT 100",Long.class)) {
            try { restore(id); }
            catch (RuntimeException e) { log.warn("Stock sync failed order={}",id,e); }
        }
    }

    // Re-drive one reviewed task only after checking its order, inventory and Redis records.
    public boolean retryReviewed(long id) {
        return db.update("UPDATE tb_order_return SET state='PENDING',attempts=0,next_try=NOW() "+
                "WHERE order_id=? AND state='REVIEW'",id)==1;
    }

    public void restore(long id) {
        List<long[]> tasks=db.query("SELECT t.voucher_id,t.user_id,t.attempts FROM tb_order_return t " +
                "JOIN tb_voucher_order o ON o.id=t.order_id AND o.status=4 AND o.user_id=t.user_id " +
                "AND o.voucher_id=t.voucher_id WHERE t.order_id=? AND t.state='PENDING'",
                (rs,n)->new long[]{rs.getLong(1),rs.getLong(2),rs.getLong(3)},id);
        if (tasks.isEmpty()) return;
        long[] task=tasks.get(0);
        String reason=null;
        try {
            if (!apply(task[0],task[1],id)) reason="IDENTITY_OR_STOCK";
        } catch (RuntimeException unavailable) {
            reason=unavailable.getClass().getSimpleName();
        }
        if (reason==null) {
            db.update("UPDATE tb_order_return SET state='DONE',reason=NULL WHERE order_id=? AND state='PENDING'",id);
        } else {
            db.update("UPDATE tb_order_return SET state=IF(attempts>=7,'REVIEW','PENDING'),reason=?,"+
                    "next_try=TIMESTAMPADD(SECOND,1 << attempts,NOW()),attempts=attempts+1 " +
                    "WHERE order_id=? AND state='PENDING' AND attempts=?",reason,id,task[2]);
            log.warn("Return deferred order={} reason={}",id,reason);
        }
    }

    private boolean apply(long voucher,long user,long id) {
        Double pending=redis.opsForZSet().score("seckill:pending:"+voucher,""+id);
        if (pending!=null && !activity.update("complete",voucher,user,id,pending.longValue(),"")) return false;
        return "OK".equals(activity.recover(voucher,"return",""+voucher,""+user,""+id));
    }

    public void refunds() {
        // For the mock channel this conditional transition is the entire refund.
        for (String flow:db.queryForList("SELECT flow_id FROM tb_mock_payment WHERE state='REFUND_PENDING' " +
                "ORDER BY created_at LIMIT 100",String.class)) {
            try {
                db.update("UPDATE tb_mock_payment SET state='REFUNDED' WHERE flow_id=? AND state='REFUND_PENDING'",flow);
            } catch (RuntimeException e) { log.warn("Mock refund pending flow={}",flow,e); }
        }
    }
}
