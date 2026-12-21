package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService.OrderRejected;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.*;

@Slf4j
@Service
@EnableScheduling
@RequiredArgsConstructor
public class SeckillRecovery {
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final SeckillActivity activity;
    private final SeckillOrderTransaction results;
    private final VoucherOrderServiceImpl publisher;
    private final Environment env;
    private final com.hmdp.observation.SeckillObservation observation;
    @Value("${hmdp.recovery.delay:60000}") private long delay;
    @Value("${hmdp.recovery.batch:50}") private int batch;
    @Value("${hmdp.recovery.limit:3}") private int limit;
    private long cursor;
    private final Map<Long,Long> offsets = new HashMap<>();

    private void isolated() {
        if (!"test".equals(System.getenv("HMDP_REGRESSION_MODE"))
                || !env.getRequiredProperty("spring.datasource.url").startsWith("jdbc:mysql://127.0.0.1:13307/hmdp?")
                || !"127.0.0.1".equals(env.getProperty("spring.redis.host"))
                || !"16379".equals(env.getProperty("spring.redis.port"))
                || !"127.0.0.1:19092".equals(env.getProperty("spring.kafka.bootstrap-servers"))
                || delay < 1 || batch < 1 || limit < 1) throw new IllegalStateException("Isolated regression only");
    }

    @Scheduled(fixedDelayString = "${hmdp.recovery.interval:10000}")
    public void tick() {
        long only = env.getProperty("hmdp.recovery.voucher",Long.class,0L);
        if (!env.getProperty("hmdp.recovery.enabled",Boolean.class,false)) return;
        isolated();
        List<Long> ids = db.queryForList("SELECT voucher_id FROM tb_seckill_voucher WHERE init_state='READY' " +
                "AND voucher_id>? AND (?=0 OR voucher_id=?) ORDER BY voucher_id LIMIT ?",Long.class,cursor,only,only,batch);
        for (long v : ids) {
            cursor = v;
            try { scan(v); }
            catch (RuntimeException e) { log.warn("Recovery voucher={} failure={}",v,e.getClass().getSimpleName()); }
        }
        if (ids.size()<batch) cursor=0;
    }

    // Rotate through pending by rank, including ties. A shrink may skip a row until the next pass.
    public void scan(long v) {
        isolated();
        String now = activity.recover(v,"health",""+v);
        if ("UNAVAILABLE".equals(now)) {
            log.warn("Recovery paused voucher={} unknown reservation data",v);
            return;
        }
        String key = "seckill:pending:"+v;
        long start;
        synchronized (offsets) { start = offsets.getOrDefault(v,0L); }
        Set<String> ids = redis.opsForZSet().rangeByScore(key,1,Long.parseLong(now)-delay,start,batch);
        synchronized (offsets) {
            if (ids.size()<batch) offsets.remove(v);
            else offsets.put(v,start+batch);
        }
        for (String id : ids) {
            try {
                String dbNext=field(v,id+":dbNext");
                if (dbNext==null || Long.parseLong(dbNext)<=Long.parseLong(now))
                    handle(v,Long.parseLong(id),"auto","timeout");
            }
            catch (RuntimeException e) { log.warn("Recovery voucher={} order={} error={}",v,id,e.getClass().getSimpleName()); }
        }
    }

    private String field(long v,String name) {
        return (String) redis.opsForHash().get("seckill:delivery:"+v,name);
    }

    private String state(VoucherOrder order) {
        try { return results.alreadyCreated(order) ? "CREATED" : "EMPTY"; }
        catch (OrderRejected rejected) { return rejected.reason.name(); }
    }

    private String handle(long v,long id,String action,String reason) {
        String key = ""+id;
        String raw = (String)redis.opsForHash().get("seckill:records:"+v,key);
        if (raw == null) {
            String receipt=field(v,key+":released");
            if (receipt!=null && receipt.matches("[1-9][0-9]*:"+v+":[0-9]+") &&
                    "TERMINATED".equals(state(new VoucherOrder().setId(id).setVoucherId(v)
                            .setUserId(Long.parseLong(receipt.split(":")[0]))))) return "ALREADY_RELEASED";
        }
        if (raw == null || !raw.matches("[1-9][0-9]*:"+v+":[1-9][0-9]*")) {
            if ("auto".equals(action)) redis.opsForValue().setIfAbsent("seckill:pause:"+v,"1");
            throw new IllegalArgumentException("Missing or invalid reservation");
        }
        String[] parts = raw.split(":");
        long user=Long.parseLong(parts[0]), time=Long.parseLong(parts[2]);
        if (!activity.update("check",v,user,id,time,"") || field(v,key)==null) {
            if ("auto".equals(action) && redis.opsForZSet().score("seckill:pending:"+v,key)!=null)
                redis.opsForValue().setIfAbsent("seckill:pause:"+v,"1");
            throw new IllegalArgumentException("Reservation mismatch");
        }
        VoucherOrder order = new VoucherOrder().setId(id).setVoucherId(v).setUserId(user);
        String decision;
        try {
            decision=state(order);
            if ("EMPTY".equals(decision) && "terminate".equals(action)) {
                if (field(v,key+":review")==null || redis.opsForZSet().score("seckill:pending:"+v,key)==null)
                    throw new IllegalArgumentException("Only reviewed pending orders");
                try { results.terminate(order,reason); }
                catch (DuplicateKeyException | OrderRejected race) { /* Read the winner outside the transaction. */ }
                decision=state(order);
                if ("EMPTY".equals(decision)) throw new IllegalStateException("No committed decision");
            }
            if ("EMPTY".equals(decision) && results.hasQualification(order)) decision="LIMIT_REACHED";
        } catch (DataAccessException failure) {
            activity.recover(v,"dbfail",""+v,parts[0],key,parts[2],""+delay);
            throw failure;
        }
        String outcome;
        if ("CREATED".equals(decision)) {
            outcome=activity.update("complete",v,user,id,time,"") ? "COMPLETE" : "MISMATCH";
        } else if ("TERMINATED".equals(decision)) {
            outcome=activity.recover(v,"release",""+v,parts[0],key,parts[2]);
        } else if (!"EMPTY".equals(decision)) {
            outcome=activity.recover(v,"review",""+v,parts[0],key,parts[2],decision);
        } else {
            outcome=activity.recover(v,"claim",""+v,parts[0],key,parts[2],""+delay,""+limit,action);
            if (outcome.matches("[0-9]+")) {
                observation.order("recovery", "retry", v, id, time, -1);
                publisher.publish(v,user,id,time,outcome);
                outcome="RETRY_"+outcome;
            }
        }
        if ("COMPLETE".equals(outcome) || "TERMINATED".equals(decision)) {
            observation.order("recovery", "TERMINATED".equals(decision) ? "terminated" : "complete", v, id, time, com.hmdp.observation.SeckillObservation.elapsed(time));
        }
        if (!"WAIT".equals(outcome)) log.info("Recovery voucher={} order={} db={} result={}",v,id,decision,outcome);
        return outcome;
    }

    /** Internal CLI: voucher [repair|terminate order reason-code]. No HTTP entry point. */
    public String command(String... args) {
        isolated();
        if (args.length!=1 && args.length!=4) throw new IllegalArgumentException("Expected voucher [action order reason]");
        long v=Long.parseLong(args[0]);
        if (v<=0) throw new IllegalArgumentException("Invalid voucher");
        if (args.length==1) return report(v);
        String action=args[1], reason=args[3];
        long id=Long.parseLong(args[2]);
        if (id<=0 || !("repair".equals(action) || "terminate".equals(action)) || !reason.matches("[A-Za-z0-9_-]{1,64}"))
            throw new IllegalArgumentException("Invalid recovery action");
        String outcome="REJECTED";
        String before=field(v,""+id);
        String error="none";
        try {
            if (!activity.recover(v,"audit",""+v).matches("[0-9]+")) throw new IllegalStateException("Invalid activity");
            outcome=handle(v,id,action,reason);
            return outcome;
        } catch (RuntimeException rejected) {
            error=rejected.getClass().getSimpleName();
            throw rejected;
        } finally {
            log.info("Operator action={} voucher={} order={} reason={} before={} outcome={} error={}",
                    action,v,id,reason,before,outcome,error);
        }
    }

    private String report(long v) {
        try { return inventoryReport(v); }
        catch (DataAccessException unavailable) {
            log.warn("T13_STOCK voucher={} status=unknown", v);
            return "UNKNOWN voucher=" + v;
        }
    }

    private String inventoryReport(long v) {
        if (!activity.recover(v,"audit",""+v).matches("[0-9]+")) {
            log.warn("T13_STOCK voucher={} status=unknown", v);
            return "UNKNOWN voucher="+v;
        }
        long stock=db.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",Long.class,v);
        long initial=Long.parseLong((String)redis.opsForHash().get("seckill:activity:"+v,"initial"));
        long remaining=Long.parseLong(redis.opsForValue().get("seckill:stock:"+v));
        long orders=db.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status<>4",Long.class,v);
        StringBuilder issues=new StringBuilder();
        long pending=redis.opsForZSet().size("seckill:pending:"+v)-1;
        int outstanding=0;
        for (Long id : db.queryForList("SELECT order_id FROM tb_order_return WHERE voucher_id=? AND state<>'DONE'",Long.class,v)) {
            boolean applied=Boolean.TRUE.equals(redis.opsForSet().isMember("seckill:returned:"+v,""+id));
            if (!applied) outstanding++;
            issues.append(" ").append(id).append(applied?"/RETURN_UNACK":"/RETURN_PENDING");
        }
        if (initial!=stock+orders || stock<remaining || stock-remaining>pending+outstanding) issues.append(" STOCK_MISMATCH");
        for (String index : Arrays.asList("pending","created")) {
            for (long start=1;;start+=batch) {
                Set<String> ids=redis.opsForZSet().range("seckill:"+index+":"+v,start,start+batch-1);
                for (String id:ids) {
                    String raw=(String)redis.opsForHash().get("seckill:records:"+v,id);
                    try {
                        String[] parts=Objects.toString(raw,"").split(":");
                        long user=Long.parseLong(parts[0]), order=Long.parseLong(id);
                        if (field(v,id)==null || !activity.update("check",v,user,order,Long.parseLong(parts[2]),""))
                            throw new IllegalArgumentException();
                        String status=state(new VoucherOrder().setId(order).setUserId(user).setVoucherId(v));
                        if (!"created".equals(index) || !"CREATED".equals(status))
                            issues.append(" ").append(order).append("/").append(index).append("/").append(status)
                                    .append("/").append(field(v,id)).append("/review=").append(field(v,id+":review"))
                                    .append("/retries=").append(field(v,id+":retries")).append("/error=").append(field(v,id+":error"));
                    } catch (IllegalArgumentException | IndexOutOfBoundsException invalid) {
                        issues.append(" INVALID:").append(id);
                    }
                }
                if (ids.size()<batch) break;
            }
        }
        long after=0;
        while (true) {
            List<Long> ids=db.queryForList("SELECT order_id FROM tb_seckill_order_result WHERE voucher_id=? AND order_id>? "+
                    "UNION SELECT id FROM tb_voucher_order WHERE voucher_id=? AND id>? ORDER BY order_id LIMIT ?",
                    Long.class,v,after,v,after,batch);
            for (long id:ids) {
                after=id;
                if (!redis.opsForHash().hasKey("seckill:records:"+v,""+id)) {
                    String receipt=field(v,id+":released");
                    if (receipt==null || !receipt.matches("[1-9][0-9]*:"+v+":[0-9]+") ||
                            !"TERMINATED".equals(state(new VoucherOrder().setId(id).setVoucherId(v)
                                    .setUserId(Long.parseLong(receipt.split(":")[0]))))) issues.append(" ORPHAN:").append(id);
                }
            }
            if (ids.size()<batch) break;
        }
        String report = "voucher="+v+" mysql="+stock+" redis="+remaining+" orders="+orders+" gap="+(stock-remaining)+issues;
        log.info("T13_STOCK initial={} pending={} outstanding={} {}", initial, pending, outstanding, report);
        return report;
    }
}
