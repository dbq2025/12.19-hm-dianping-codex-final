package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.consumer.SeckillVoucherConsumer;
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
@lombok.extern.slf4j.Slf4j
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

    @Resource
    private ObjectMapper mapper;

    private void delivery(long voucher, long user, long order, long time, Throwable error) {
        String state = error == null ? "SENT" : "FAILED:" + error.getClass().getSimpleName();
        try {
            if (!activity.update("delivery",voucher,user,order,time,state))
                log.warn("Delivery mismatch order={}",order);
        } catch (RuntimeException unavailable) {
            log.warn("Delivery status unavailable order={} state={}",order,state);
        }
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        String result = activity.reserve(voucherId, userId, orderId);
        if (result != null && result.startsWith("OLD:")) return Result.ok(Long.valueOf(result.substring(4)));
        if ("EMPTY".equals(result)) return Result.fail("库存不足");
        if ("EARLY".equals(result)) return Result.fail("活动未开始");
        if ("ENDED".equals(result)) return Result.fail("活动已结束");
        if (result == null || !result.startsWith("NEW:")) return Result.fail("秒杀库存暂不可用");
        long time = Long.parseLong(result.substring(4));
        String key = Long.toString(orderId);
        String message = mapper.createObjectNode().put("version",1).put("orderId",key)
                .put("userId",userId.toString()).put("voucherId",voucherId.toString()).put("acceptedAt",time).toString();
        try {
            kafkaTemplate.send(SeckillVoucherConsumer.TOPIC,key,message).addCallback(
                    sent -> delivery(voucherId,userId,orderId,time,null),
                    error -> delivery(voucherId,userId,orderId,time,error));
        } catch (RuntimeException error) {
            delivery(voucherId,userId,orderId,time,error);
        }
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
