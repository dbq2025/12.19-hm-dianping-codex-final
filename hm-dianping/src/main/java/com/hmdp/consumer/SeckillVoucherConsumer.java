package com.hmdp.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillActivity;
import com.hmdp.service.impl.SeckillOrderTransaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillVoucherConsumer {
    public static final String TOPIC = "seckill-voucher-order";
    public static final String ID = "seckill-v1";
    private final IVoucherOrderService orders;
    private final SeckillOrderTransaction results;
    private final SeckillActivity activity;
    private final ObjectMapper mapper;
    private final com.hmdp.observation.SeckillObservation observation;

    private long id(JsonNode value) {
        if (!value.isTextual() || !value.asText().matches("[1-9][0-9]{0,18}"))
            throw new IllegalArgumentException("invalid id");
        return Long.parseLong(value.asText());
    }

    public JsonNode validate(String key, String value) {
        JsonNode json;
        try {
            json = mapper.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(value);
        } catch (Exception invalid) {
            throw new IllegalArgumentException("invalid JSON");
        }
        if (json == null || !json.path("version").isInt() || json.path("version").asInt() != 1
                || !json.path("acceptedAt").isIntegralNumber() || !json.path("acceptedAt").canConvertToLong()
                || json.path("acceptedAt").asLong() <= 0 || !Long.toString(id(json.path("orderId"))).equals(key))
            throw new IllegalArgumentException("invalid envelope");
        id(json.path("userId"));
        id(json.path("voucherId"));
        return json;
    }

    public VoucherOrder verifiedOrder(String key, JsonNode json) {
        long order = Long.parseLong(key);
        long user = json.get("userId").asLong();
        long voucher = json.get("voucherId").asLong();
        long time = json.get("acceptedAt").asLong();
        VoucherOrder entity = new VoucherOrder().setId(order).setUserId(user).setVoucherId(voucher);
        results.alreadyCreated(entity); // Reject conflicting identities and terminal decisions before dispatch.
        if (!activity.update("check",voucher,user,order,time,""))
            throw new IllegalArgumentException("reservation mismatch");
        return entity;
    }

    @KafkaListener(id=ID, idIsGroup=false, topics=TOPIC, containerFactory="orderFactory",
            autoStartup="${hmdp.seckill.consume:false}")
    public void processMessage(ConsumerRecord<String,String> record) {
        try { process(record); } catch (RuntimeException failure) { observation.count("consume", "failed"); throw failure; }
    }

    private void process(ConsumerRecord<String,String> record) {
        JsonNode json = validate(record.key(),record.value());
        VoucherOrder entity = verifiedOrder(record.key(),json);
        IVoucherOrderService.Creation result;
        try {
            result = orders.createVoucherOrder(entity);
        } catch (IVoucherOrderService.OrderRejected rejected) {
            observation.order("consume_attempt", "rejected", entity.getVoucherId(), entity.getId(), json.get("acceptedAt").asLong(), -1);
            if (rejected.reason != IVoucherOrderService.Rejection.TERMINATED) {
                activity.update("review",entity.getVoucherId(),entity.getUserId(),entity.getId(),
                        json.get("acceptedAt").asLong(),rejected.reason.name());
            }
            throw rejected;
        }
        log.info("Seckill {} order={} partition={} offset={}",result,entity.getId(),record.partition(),record.offset());
        long time = json.get("acceptedAt").asLong();
        observation.order("consume", result.name().toLowerCase(java.util.Locale.ROOT), entity.getVoucherId(), entity.getId(), time,
                result == IVoucherOrderService.Creation.CREATED ? com.hmdp.observation.SeckillObservation.elapsed(time) : -1);
        if (!activity.update("complete",entity.getVoucherId(),entity.getUserId(),entity.getId(),time,""))
            throw new IllegalStateException("reservation completion failed");
    }
}
