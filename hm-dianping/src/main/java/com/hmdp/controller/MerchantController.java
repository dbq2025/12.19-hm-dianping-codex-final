package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.service.ShopAccess;
import com.hmdp.service.cache.VoucherListCacheService;
import com.hmdp.service.impl.SeckillActivity;
import com.hmdp.service.impl.VoucherSales;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import javax.servlet.http.HttpServletResponse;
import java.util.*;

@RestController
@RequestMapping("/merchant")
@RequiredArgsConstructor
public class MerchantController {
    private final JdbcTemplate db;
    private final ShopAccess access;
    private final SeckillActivity activity;
    private final VoucherSales sales;
    private final VoucherListCacheService cache;

    private final com.hmdp.service.impl.CouponService coupons;

    @PostMapping("/shops/{id}/redeem")
    public Result redeem(@PathVariable("id") long id,@RequestBody com.fasterxml.jackson.databind.JsonNode body) {
        if (body.size()!=1 || !body.path("code").isTextual()) return Result.fail("核销参数错误");
        return coupons.redeem(id,body.get("code").asText());
    }

    @ModelAttribute
    public void privateResponse(HttpServletResponse response) {
        response.setHeader("Cache-Control","no-store");
    }

    @GetMapping("/shops")
    public Result shops() {
        return Result.ok(db.queryForList("SELECT s.id,s.name FROM tb_shop s JOIN tb_shop_merchant m "+
                "ON m.shop_id=s.id WHERE m.user_id=? ORDER BY s.id",UserHolder.getUser().getId()));
    }

    @GetMapping("/shops/{id}/vouchers")
    public Result list(@PathVariable("id") long id,@RequestParam(value="page",defaultValue="1") int page) {
        access.requireOwner(id);
        if (page<1) return Result.fail("页码无效");
        List<Map<String,Object>> rows=db.queryForList("SELECT v.id,v.title,CAST(v.type AS UNSIGNED) AS type,CAST(v.status AS UNSIGNED) AS status,v.pay_value AS payValue,"+
                "s.init_state AS initState FROM tb_voucher v LEFT JOIN tb_seckill_voucher s ON s.voucher_id=v.id "+
                "WHERE v.shop_id=? ORDER BY v.id DESC LIMIT 20 OFFSET ?",id,(page-1)*20L);
        sales.decorate(rows);
        return Result.ok(rows);
    }

    @PutMapping("/vouchers/{id}/off-shelf")
    public Result close(@PathVariable("id") long id,@RequestBody(required=false) String body) {
        List<Map<String,Object>> rows=db.queryForList("SELECT shop_id,CAST(type AS UNSIGNED) AS type,status FROM tb_voucher WHERE id=?",id);
        Long shop=rows.isEmpty()?null:Long.valueOf(rows.get(0).get("shop_id").toString());
        access.requireOwner(shop);
        if (body!=null && !body.isEmpty()) return Result.fail("无需请求体");
        Map<String,Object> row=rows.get(0);
        if ("1".equals(row.get("type").toString())) activity.close(id);
        else if (db.update("UPDATE tb_voucher SET status=2 WHERE id=? AND shop_id=? AND status=1",id,shop)==0
                && db.queryForObject("SELECT status FROM tb_voucher WHERE id=?",Integer.class,id)!=2)
            return Result.fail("无法下架");
        cache.invalidate(shop);
        return Result.ok();
    }
}
