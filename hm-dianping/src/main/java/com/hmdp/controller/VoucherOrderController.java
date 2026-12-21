package com.hmdp.controller;


import com.hmdp.dto.Result;
import com.hmdp.service.impl.SeckillOrderQuery;
import com.hmdp.utils.UserHolder;
import org.springframework.dao.DataAccessException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ExceptionHandler;
import javax.servlet.http.HttpServletResponse;
import com.hmdp.service.IVoucherOrderService;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;

import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 虎哥
 */
@RestController
@RequestMapping("/voucher-order")
public class VoucherOrderController {

    @Resource
    private IVoucherOrderService voucherOrderService;

    @Resource
    private SeckillOrderQuery query;

    @Resource
    private com.hmdp.service.impl.RegularOrders regular;

    @Resource
    private com.hmdp.service.impl.OrderLifecycle lifecycle;

    @Resource
    private com.hmdp.service.impl.CouponService coupons;

    @Resource
    private com.hmdp.service.impl.OrderRefunds refunds;

    @GetMapping("usable")
    public Result usable(@RequestParam(value="before",required=false) Long before,HttpServletResponse response) {
        response.setHeader("Cache-Control","no-store");
        if (before!=null && before<=0) return Result.fail("分页参数无效");
        return query.usable(UserHolder.getUser().getId(),before);
    }

    @PostMapping("{orderId}/{action:pay|cancel|code|refund}")
    public Result change(@PathVariable("orderId") long id, @PathVariable("action") String action,
                         javax.servlet.http.HttpServletRequest request,HttpServletResponse response,
                         @org.springframework.web.bind.annotation.RequestBody(required=false) byte[] body) {
        if (request.getQueryString()!=null || (body!=null && body.length>0)) return Result.fail("操作参数错误");
        response.setHeader("Cache-Control","no-store");
        long user=UserHolder.getUser().getId();
        if ("code".equals(action)) return coupons.issue(id,user);
        if ("refund".equals(action)) return refunds.apply(id,user);
        return lifecycle.act(id,UserHolder.getUser().getId(),"pay".equals(action));
    }

    @PostMapping("regular/{id}")
    public Result regular(@PathVariable("id") long id,
                          @org.springframework.web.bind.annotation.RequestBody com.fasterxml.jackson.databind.JsonNode body) {
        if (body.size()!=1 || !body.path("requestId").isTextual()) return Result.fail("购买参数错误");
        return regular.buy(UserHolder.getUser().getId(),id,body.get("requestId").asText());
    }

    @GetMapping("mine")
    public Result mine(@RequestParam(value = "before", required = false) Long before, HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-store");
        if (before != null && before <= 0) return Result.fail("分页参数无效");
        return query.mine(UserHolder.getUser().getId(), before);
    }

    @GetMapping("{orderId}")
    public Result detail(@PathVariable("orderId") long id, HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-store");
        return query.detail(UserHolder.getUser().getId(), id);
    }

    @ExceptionHandler(DataAccessException.class)
    public Result unavailable() {
        return Result.fail("暂时无法确认订单状态，请稍后到我的订单查看");
    }

    @com.hmdp.limiter.annotation.RateLimiter(value = "seckill", message = "抢券请求过多，请稍后再试或到我的订单确认")
    @PostMapping("seckill/{id}")
    public Result seckillVoucher(@PathVariable("id") Long voucherId) {
        return voucherOrderService.seckillVoucher(voucherId);
    }
}
