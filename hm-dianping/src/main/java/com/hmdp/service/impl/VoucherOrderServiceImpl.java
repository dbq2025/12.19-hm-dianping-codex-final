package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private SeckillOrderTransaction orderTransaction;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private SeckillActivity activity;
    @Resource
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        String result = activity.reserve(voucherId, userId, orderId);
        if (result != null && result.startsWith("OLD:")) return Result.ok(Long.valueOf(result.substring(4)));
        if ("EMPTY".equals(result)) return Result.fail("库存不足");
        if ("EARLY".equals(result)) return Result.fail("活动未开始");
        if ("ENDED".equals(result)) return Result.fail("活动已结束");
        if (!"NEW".equals(result)) return Result.fail("秒杀库存暂不可用");

        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setId(orderId);    // 订单ID
        voucherOrder.setUserId(userId); // 用户ID
        voucherOrder.setVoucherId(voucherId); // 优惠券ID

        // 3.指定Topic发送Kafka消息  【秒杀链路消息队列使用】-2
        kafkaTemplate.send("seckill-voucher-order", voucherOrder.toString());

        // 4.返回订单id
        return Result.ok(orderId);
    }

    @Override
    public Creation createVoucherOrder(VoucherOrder order) {
        try {
            return orderTransaction.create(order);
        } catch (DuplicateKeyException duplicate) {
            // The losing transaction is rolled back. Read the winner from a fresh snapshot.
            if (orderTransaction.alreadyCreated(order)) {
                return Creation.REPLAY;
            }
            if (orderTransaction.hasQualification(order)) {
                throw new OrderRejected(Rejection.LIMIT_REACHED, order.getId());
            }
            throw duplicate;
        }
    }
}
