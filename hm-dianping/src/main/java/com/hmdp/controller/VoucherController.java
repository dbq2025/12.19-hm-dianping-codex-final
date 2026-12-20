package com.hmdp.controller;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.hmdp.utils.PublicAccess;
import com.hmdp.dto.Result;
import com.hmdp.entity.Voucher;
import com.hmdp.service.IVoucherService;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 虎哥
 */
@RestController
@RequestMapping("/voucher")
public class VoucherController {

    // 只接收券本身的字段，不允许通过请求补充商户身份。
    public static class PublishRequest extends Voucher {
        @JsonAnySetter
        public void rejectUnknown(String field, Object value) {
            throw new IllegalArgumentException("不支持的发券字段");
        }
    }

    @Resource
    private IVoucherService voucherService;

    /**
     * 新增秒杀券
     * @param voucher 优惠券信息，包含秒杀信息
     * @return 优惠券id
     */
    @PostMapping("seckill")
    public Result addSeckillVoucher(@RequestBody PublishRequest voucher) {
        voucherService.addSeckillVoucher(voucher);
        return Result.ok(voucher.getId());
    }

    /**
     * 新增普通券
     * @param voucher 优惠券信息
     * @return 优惠券id
     */
    @PostMapping
    public Result addVoucher(@RequestBody PublishRequest voucher) {
        voucherService.addRegularVoucher(voucher);
        return Result.ok(voucher.getId());
    }


    /**
     * 查询店铺的【秒杀】优惠券列表
     * @param shopId 店铺id
     * @return 优惠券列表
     */
    @PublicAccess
    @GetMapping("/list/{shopId}")
    public Result queryVoucherOfShop(@PathVariable("shopId") Long shopId) {
       return voucherService.queryVoucherOfShop(shopId);
    }
}
