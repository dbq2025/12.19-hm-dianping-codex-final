package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;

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
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private KafkaTemplate<String, Object> kafkaTemplate;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        // 1.执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        // 2.判断结果
        if (Long.valueOf(1).equals(result)) {
            return Result.fail("库存不足");
        }
        if (Long.valueOf(2).equals(result)) {
            return Result.fail("重复下单");
        }
        if (!Long.valueOf(0).equals(result)) {
            return Result.fail("秒杀库存暂不可用");
        }
        // 有购买资格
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
