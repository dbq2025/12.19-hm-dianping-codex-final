package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.service.ShopAccess;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.cache.VoucherListCacheService;
import com.hmdp.service.cache.CacheInvalidation;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    @Resource
    private ShopAccess shopAccess;

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private SeckillActivity activity;
    @Resource
    private VoucherListCacheService voucherListCacheService;
    @Resource
    private CacheInvalidation invalidation;

    @Resource
    private VoucherSales sales;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 【秒杀优惠券信息多级缓存改造】查询优惠券信息（L1 Caffeine + L2 Redis）
        List<Voucher> vouchers = voucherListCacheService.getVoucherByShopId(shopId);
        // 返回结果
        return Result.ok(sales.display(vouchers));
    }

    private void checkPublisher(Voucher voucher) {
        shopAccess.requireOwner(voucher.getShopId());
        if (voucher.getTitle()==null || voucher.getTitle().trim().isEmpty() || voucher.getTitle().length()>255
                || voucher.getSubTitle()!=null && voucher.getSubTitle().length()>255
                || voucher.getRules()!=null && voucher.getRules().length()>1024
                || voucher.getPayValue()==null || voucher.getActualValue()==null || voucher.getPayValue()<1
                || voucher.getPayValue()>voucher.getActualValue() || voucher.getActualValue()>99999999)
            throw new IllegalArgumentException("标题、规则或金额无效");
        voucher.setTitle(voucher.getTitle().trim());
        if (voucher.getStatus()!=null || voucher.getId() != null || voucher.getCreateTime() != null || voucher.getUpdateTime() != null) {
            throw new IllegalArgumentException("不能指定系统字段");
        }
    }

    @Override
    @Transactional
    public void addRegularVoucher(Voucher voucher) {
        checkPublisher(voucher);
        if (voucher.getType() != null && voucher.getType() != 0) throw new IllegalArgumentException("普通券类型错误");
        if (voucher.getStock()!=null || voucher.getBeginTime()!=null || voucher.getEndTime()!=null)
            throw new IllegalArgumentException("普通券不能指定秒杀参数");
        voucher.setType(0).setStatus(1);
        if (!save(voucher)) throw new IllegalStateException("保存优惠券失败");
        invalidation.record(com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY, voucher.getShopId());
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        checkPublisher(voucher);
        if (!Integer.valueOf(1).equals(voucher.getType()) || voucher.getStock() == null || voucher.getStock() <= 0
                || voucher.getBeginTime() == null || voucher.getEndTime() == null
                || !voucher.getEndTime().withNano(0).isAfter(java.time.LocalDateTime.now(java.time.ZoneId.of("Asia/Shanghai")))
                || !voucher.getBeginTime().withNano(0).isBefore(voucher.getEndTime().withNano(0)))
            throw new IllegalArgumentException("秒杀活动参数无效");
        voucher.setBeginTime(voucher.getBeginTime().withNano(0));
        voucher.setEndTime(voucher.getEndTime().withNano(0));
        voucher.setStatus(1);
        // 保存优惠券
        if (!save(voucher)) {
            throw new IllegalStateException("保存优惠券失败");
        }
        // 保存秒杀信息
        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        if (!seckillVoucherService.save(seckillVoucher)) {
            throw new IllegalStateException("保存秒杀信息失败");
        }

        long id = voucher.getId();
        activity.pending(id);
        invalidation.record(com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY, voucher.getShopId());
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    activity.initialize(id);
                } catch (RuntimeException e) {
                    log.error("券 {} 已提交，初始化待核对或重试", id, e);
                }
            }
        });
    }
}
