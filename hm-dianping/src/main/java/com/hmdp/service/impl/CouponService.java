package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.service.ShopAccess;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.*;

@Service
@RequiredArgsConstructor
public class CouponService {
    private final JdbcTemplate db;
    private final ShopAccess access;
    private final SecureRandom random = new SecureRandom();

    static final String END = "DATE_ADD(o.pay_time, INTERVAL 30 DAY)";
    static final String ACTIVE = "o.pay_time<=NOW() AND NOW()<"+END;
    static final String FLOW = "(SELECT MIN(p.flow_id) FROM tb_mock_payment p WHERE p.order_id=o.id " +
            "AND p.state='PAID' AND p.amount=o.pay_value HAVING COUNT(*)=1)";
    static final String VALID = "o.pay_deadline IS NOT NULL AND o.pay_time IS NOT NULL " +
            "AND o.pay_value BETWEEN 1 AND 99999999 AND "+FLOW+" IS NOT NULL AND " +
            "((v.type=0 AND o.regular_request_id IS NOT NULL AND NOT EXISTS " +
            "(SELECT 1 FROM tb_seckill_order_result x WHERE x.order_id=o.id)) OR " +
            "(v.type=1 AND o.regular_request_id IS NULL AND EXISTS (SELECT 1 FROM tb_seckill_order_result x " +
            "WHERE x.order_id=o.id AND x.voucher_id=o.voucher_id AND x.user_id=o.user_id AND x.result='CREATED')))";

    private byte[] digest(String code) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(code.getBytes(StandardCharsets.US_ASCII));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Transactional
    public Result issue(long id,long user) {
        if (lockOrder(db,id,user)!=2) return Result.fail("订单不可用");
        byte[] bytes=new byte[16];
        random.nextBytes(bytes);
        String code=Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        byte[] hash=digest(code);
        int changed=db.update("INSERT INTO tb_order_redemption(order_id,digest,expires_at,shop_id) " +
                "SELECT o.id,?,LEAST(NOW()+INTERVAL 5 MINUTE,"+END+"),v.shop_id " +
                "FROM tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id WHERE o.id=? AND "+VALID+
                " AND "+ACTIVE+" ON DUPLICATE KEY UPDATE digest=VALUES(digest),expires_at=VALUES(expires_at)",
                hash,id);
        if (changed==0) return Result.fail("券已过期或订单待核查");
        Map<String,Object> result=db.queryForMap("SELECT UNIX_TIMESTAMP(expires_at) AS expiresAt,"+
                "UNIX_TIMESTAMP() AS serverNow FROM tb_order_redemption WHERE order_id=? AND digest=?",id,hash);
        result.put("code",code);
        return Result.ok(result);
    }

    static int lockOrder(JdbcTemplate db,long id,long user) {
        return db.query("SELECT status FROM tb_voucher_order WHERE id=? AND user_id=? FOR UPDATE",
                rs -> { return rs.next()?rs.getInt(1):0; },id,user);
    }

    // The first digest lookup only locates the order. Re-read after waiting for the order lock.
    @Transactional(isolation=Isolation.READ_COMMITTED)
    public Result redeem(long shop,String code) {
        access.requireOwner(shop);
        if (!code.matches("[a-zA-Z0-9_-]{22}")) return Result.fail("核销码无效");
        byte[] hash=digest(code);
        List<Long> ids=db.queryForList("SELECT order_id FROM tb_order_redemption WHERE digest=? AND shop_id=?",
                Long.class,hash,shop);
        if (ids.isEmpty()) return Result.fail("核销码无效或门店不符");
        long id=ids.get(0), operator=UserHolder.getUser().getId();
        Integer state=db.query("SELECT status FROM tb_voucher_order WHERE id=? FOR UPDATE",
                rs -> {return rs.next()?rs.getInt(1):null;},id);
        if (state==null || db.queryForList("SELECT order_id FROM tb_order_redemption WHERE order_id=? " +
                "AND shop_id=? AND digest=? FOR UPDATE",Long.class,id,shop,hash).isEmpty())
            return Result.fail("核销码无效");
        if (db.queryForList("SELECT shop_id FROM tb_shop_merchant WHERE shop_id=? AND user_id=? FOR UPDATE",
                Long.class,shop,operator).isEmpty())
            throw new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.FORBIDDEN,"无权管理该门店");
        if (state==3) return Result.fail("已核销，请勿重复操作");
        if (state!=2) return Result.fail("订单已失效或正在退款");
        int used=db.update("UPDATE tb_voucher_order o JOIN tb_voucher v ON v.id=o.voucher_id " +
                "JOIN tb_order_redemption r ON r.order_id=o.id SET o.status=3,o.use_time=NOW() " +
                "WHERE o.id=? AND o.status=2 AND v.shop_id=? AND r.expires_at>NOW() AND "+ACTIVE+" AND "+VALID,id,shop);
        if (used!=1) return Result.fail("核销码已过期或订单不可用");
        if (db.update("UPDATE tb_order_redemption SET operator_id=? WHERE order_id=? AND operator_id IS NULL",
                operator,id)!=1) throw new IllegalStateException("Redemption conflict");
        return Result.ok("已核销");
    }
}
