package com.hmdp.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hmdp.service.IVoucherOrderService.OrderRejected;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
public class OrderQuarantine {
    public static final String DLT = SeckillVoucherConsumer.TOPIC + ".DLT";
    private final KafkaTemplate<String,Object> template;
    private final ObjectMapper mapper;

    public void isolate(ConsumerRecord<?,?> record, Exception failure) {
        Throwable cause = failure;
        while (cause.getCause() != null) cause = cause.getCause();
        String source = record.topic() + ":" + record.partition() + ":" + record.offset();
        String reason = cause instanceof OrderRejected ? ((OrderRejected)cause).reason.name()
                : cause instanceof NumberFormatException ? "invalid id" :
                cause instanceof IllegalArgumentException ? cause.getMessage() : cause.getClass().getSimpleName();
        org.apache.kafka.common.header.Header attempts = record.headers().lastHeader("seckill-attempt");
        ObjectNode bad = mapper.createObjectNode().put("source",source).put("reason",reason)
                .put("key",(String)record.key()).put("value",(String)record.value())
                .put("attempts",attempts == null ? 1 : java.nio.ByteBuffer.wrap(attempts.value()).getInt());
        try {
            template.send(DLT,source,bad.toString()).get(10,TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot isolate " + source,e);
        }
    }

    public void replay(String source, ConsumerRecord<String,String> isolated, SeckillVoucherConsumer listener) throws Exception {
        JsonNode bad = mapper.readTree(isolated.value());
        if (!DLT.equals(isolated.topic()) || !source.equals(isolated.key()) || !source.equals(bad.path("source").asText())
                || !source.matches(SeckillVoucherConsumer.TOPIC + ":[0-9]+:[0-9]+"))
            throw new IllegalArgumentException("Invalid quarantine coordinates");
        String key = bad.path("key").textValue();
        String value = bad.path("value").textValue();
        listener.verifiedOrder(key,listener.validate(key,value));
        template.send(SeckillVoucherConsumer.TOPIC,key,value).get(10,TimeUnit.SECONDS);
    }
}
