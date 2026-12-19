package com.hmdp.config;

import com.hmdp.consumer.OrderQuarantine;
import com.hmdp.service.IVoucherOrderService.OrderRejected;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object,Object> orderFactory(
            ConsumerFactory<Object,Object> consumers, OrderQuarantine quarantine) {
        ConcurrentKafkaListenerContainerFactory<Object,Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumers);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        DefaultErrorHandler handler = new DefaultErrorHandler(quarantine::isolate,new FixedBackOff(300L,2));
        handler.addNotRetryableExceptions(IllegalArgumentException.class,OrderRejected.class);
        handler.setRetryListeners((record, error, attempt) -> {
            record.headers().remove("seckill-attempt");
            record.headers().add("seckill-attempt", java.nio.ByteBuffer.allocate(4).putInt(attempt).array());
        });
        factory.setCommonErrorHandler(handler);
        return factory;
    }
}
