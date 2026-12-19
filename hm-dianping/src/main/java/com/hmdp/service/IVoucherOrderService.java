package com.hmdp.service;

import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.extension.service.IService;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {

    Result seckillVoucher(Long voucherId);

    Creation createVoucherOrder(VoucherOrder voucherOrder);

    enum Creation { CREATED, REPLAY }

    enum Rejection { INVALID_ACTIVITY, NO_STOCK, LIMIT_REACHED, CONFLICT, TERMINATED }

    class OrderRejected extends RuntimeException {
        public final Rejection reason;

        public OrderRejected(Rejection reason, Long orderId) {
            super(reason + " orderId=" + orderId);
            this.reason = reason;
        }
    }
}
