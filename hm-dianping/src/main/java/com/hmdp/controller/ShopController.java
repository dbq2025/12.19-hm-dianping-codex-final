package com.hmdp.controller;

import com.hmdp.utils.PublicAccess;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.limiter.annotation.RateLimiter;
import com.hmdp.service.IShopService;
import com.hmdp.utils.SystemConstants;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import javax.annotation.Resource;

/**
 * <p>
 * 前端控制器
 * </p>
 *
 * @author 虎哥
 */
@RestController
@RequestMapping("/shop")
public class ShopController {

    @Resource
    public IShopService shopService;

    /**
     * 根据id查询商铺信息
     * @param id 商铺id
     * @return 商铺详情数据
     */
    @PublicAccess
    @GetMapping("/{id}")
    public Result queryShopById(@PathVariable("id") Long id) {
        return shopService.queryById(id);
    }

    @PostMapping
    public Result saveShop() {
        throw new ResponseStatusException(HttpStatus.FORBIDDEN, "暂未开放自助建店");
    }

    /**
     * 更新商铺信息
     * @param shop 商铺数据
     * @return 无
     */
    @PutMapping
    public Result updateShop(@RequestBody Shop shop) {
        // 写入数据库
        return shopService.update(shop);
    }

    /**
     * 【滑动窗口限流】-4
     * 根据商铺类型分页查询商铺信息
     * 举例测试滑动窗口限流，这里设置的参数的意思是 在window=5秒窗口时间内，限制访问次数是limit=5次，若5秒内超过5次则会限流(即限制访问)
     * 测试：  http://localhost:8081/shop/of/type?typeId=1
     * @param typeId 商铺类型
     * @param current 页码
     * @return 商铺列表
     */
    @RateLimiter(
            key = "coupon:seckill:",
            window = 5,
            limit = 5,
            message = "查询次数过多，请稍后再试",
            type = RateLimiter.LimitType.METHOD
    )
    @PublicAccess
    @GetMapping("/of/type")
    public Result queryShopByType(
            @RequestParam("typeId") Integer typeId,
            @RequestParam(value = "current", defaultValue = "1") Integer current,
            @RequestParam(value = "x", required = false) Double x,
            @RequestParam(value = "y", required = false) Double y) {
       return shopService.queryShopByType(typeId, current, x, y);
    }

    /**
     * 根据商铺名称关键字分页查询商铺信息
     * @param name 商铺名称关键字
     * @param current 页码
     * @return 商铺列表
     */
    @PublicAccess
    @GetMapping("/of/name")
    public Result queryShopByName(
            @RequestParam(value = "name", required = false) String name,
            @RequestParam(value = "current", defaultValue = "1") Integer current
    ) {
        // 根据类型分页查询
        Page<Shop> page = shopService.query()
                .orderByAsc("id")
                .like(StrUtil.isNotBlank(name), "name", name)
                .page(new Page<>(current, SystemConstants.MAX_PAGE_SIZE));
        // 返回数据
        return Result.ok(page.getRecords());
    }
}
