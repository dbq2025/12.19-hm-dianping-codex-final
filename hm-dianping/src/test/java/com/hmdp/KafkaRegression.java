package com.hmdp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.consumer.OrderQuarantine;
import com.hmdp.consumer.SeckillVoucherConsumer;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillActivity;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.concurrent.ListenableFuture;

import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.hmdp.consumer.SeckillVoucherConsumer.TOPIC;
import static org.junit.jupiter.api.Assertions.*;

final class KafkaRegression {
    private final ConfigurableApplicationContext context;
    private final ObjectMapper json = new ObjectMapper();
    private final JdbcTemplate db;
    private final SeckillActivity activity;
    private final KafkaTemplate<String,Object> producer;
    private final MessageListenerContainer container;
    private final SeckillVoucherConsumer listener;
    private final OrderQuarantine quarantine;
    private final String broker;
    private final String group;
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC,0);

    @SuppressWarnings("unchecked")
    KafkaRegression(ConfigurableApplicationContext context) {
        this.context = context;
        db = context.getBean(JdbcTemplate.class);
        activity = context.getBean(SeckillActivity.class);
        producer = context.getBean(KafkaTemplate.class);
        listener = context.getBean(SeckillVoucherConsumer.class);
        quarantine = context.getBean(OrderQuarantine.class);
        container = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer(SeckillVoucherConsumer.ID);
        group = context.getEnvironment().getRequiredProperty("spring.kafka.consumer.group-id");
        broker = context.getEnvironment().getRequiredProperty("spring.kafka.bootstrap-servers");
        assertEquals("127.0.0.1:19092",broker);
    }

    // The isolated broker creates one partition. Assign directly, never join the business group.
    List<ConsumerRecord<String,String>> read(String topic,int count) {
        Properties props = new Properties();
        props.put("bootstrap.servers",broker);
        props.put("enable.auto.commit","false");
        TopicPartition p = new TopicPartition(topic,0);
        try (KafkaConsumer<String,String> probe = new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer())) {
            probe.assign(Collections.singleton(p));
            probe.seekToBeginning(Collections.singleton(p));
            List<ConsumerRecord<String,String>> rows = new ArrayList<>();
            for (int i=0; i<20 && rows.size()<count; i++) probe.poll(Duration.ofMillis(500)).forEach(rows::add);
            assertTrue(rows.size()>=count,"missing records on " + topic);
            return rows;
        }
    }

    void probe(long voucher, Map<Long,Long> expected) throws Exception {
        Map<Long,Long> seen = new HashMap<>();
        for (ConsumerRecord<String,String> row : read(TOPIC,5)) {
            JsonNode event = listener.validate(row.key(),row.value());
            assertEquals(voucher,event.get("voucherId").asLong());
            assertNull(seen.put(Long.valueOf(row.key()),event.get("userId").asLong()));
        }
        assertEquals(expected,seen);
        assertEquals(5, db.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result r JOIN tb_voucher_order o " +
                "ON r.order_id=o.id AND r.user_id=o.user_id AND r.voucher_id=o.voucher_id WHERE r.result='CREATED' AND r.voucher_id=?",
                Integer.class,voucher).intValue());
        System.out.println("T04 broker tuples=5 CREATED=5");
    }

    long offset() throws Exception {
        try (AdminClient admin = AdminClient.create(Collections.singletonMap("bootstrap.servers",broker))) {
            OffsetAndMetadata committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(8,TimeUnit.SECONDS).get(PARTITION);
            return committed == null ? -1 : committed.offset();
        }
    }

    void advanced(long sent) throws Exception {
        for (int i=0; i<60; i++) {
            if (offset()>sent) return;
            Thread.sleep(250);
        }
        fail("offset stuck at " + offset());
    }

    String reserve(long voucher,long id) {
        assertEquals(0,db.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result WHERE order_id=?",Integer.class,id).intValue());
        String result = activity.reserve(voucher,81001,id);
        assertTrue(result.startsWith("NEW:"));
        return json.createObjectNode().put("version",1).put("orderId",""+id).put("userId","81001")
                .put("voucherId",""+voucher).put("acceptedAt",Long.parseLong(result.substring(4))).toString();
    }

    long send(String key,String value) throws Exception {
        RecordMetadata metadata = producer.send(TOPIC,key,value).get(10,TimeUnit.SECONDS).getRecordMetadata();
        assertEquals(0,metadata.partition());
        return metadata.offset();
    }

    private void check(long voucher,int expected) {
        assertEquals(expected,db.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",Integer.class,voucher).intValue());
        assertEquals(expected,db.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=?",Integer.class,voucher).intValue());
        assertEquals(5-expected,db.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",Integer.class,voucher).intValue());
    }

    void isolation(long voucher) throws Exception {
        AtomicInteger blocked = new AtomicInteger();
        String event = reserve(voucher,840001);
        KafkaTemplate<String,Object> broken = new KafkaTemplate<String,Object>(producer.getProducerFactory()) {
            @Override
            public ListenableFuture<SendResult<String,Object>> send(String topic,String key,Object value) {
                blocked.incrementAndGet();
                throw new IllegalStateException("DLT unavailable");
            }
        };
        ReflectionTestUtils.setField(quarantine,"template",broken);
        long first;
        try {
            first = send("bad","{");
            for (int i=0;i<50 && blocked.get()==0;i++) Thread.sleep(100);
            assertTrue(blocked.get()>0);
            assertEquals(first,offset());
        } finally {
            ReflectionTestUtils.setField(quarantine,"template",producer);
        }
        send("bad","VoucherOrder(id=1)");
        send("840001",event.replace("\"version\":1","\"version\":2"));
        long badKey = send("840002",event);
        advanced(badKey);
        check(voucher,0);
        db.execute("ALTER TABLE tb_voucher_order ADD CONSTRAINT t04_failure CHECK(id<>840001)");
        try {
            advanced(send("840001",event));
            check(voucher,0);
        } finally {
            db.execute("ALTER TABLE tb_voucher_order DROP CHECK t04_failure");
        }
        List<ConsumerRecord<String,String>> isolated = read(OrderQuarantine.DLT,5);
        ConsumerRecord<String,String> invalid = isolated.get(0);
        assertThrows(IllegalArgumentException.class,() -> quarantine.replay(invalid.key(),invalid,listener));
        ConsumerRecord<String,String> retry = isolated.get(4);
        assertEquals(3,json.readTree(retry.value()).get("attempts").asInt());
        System.out.println("T04 actual retry attempts=" + json.readTree(retry.value()).get("attempts"));
        quarantine.replay(retry.key(),retry,listener);
        advanced(badKey+2);
        check(voucher,1);
        advanced(send("840001",event));
        check(voucher,1);
        advanced(send("840001",event.replace("81001","81002")));
        ConsumerRecord<String,String> conflict = read(OrderQuarantine.DLT,6).get(5);
        assertEquals("CONFLICT",json.readTree(conflict.value()).get("reason").asText());
        assertThrows(IVoucherOrderService.OrderRejected.class,() -> quarantine.replay(conflict.key(),conflict,listener));
        check(voucher,1);
        System.out.println("T04 DLT blocked offset=" + first + " isolated=6 rollback=clean replay=1");
    }

    private static Path runFile(String name) {
        return Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),name);
    }

    static void child(ConfigurableApplicationContext context) throws InterruptedException {
        KafkaRegression test = new KafkaRegression(context);
        ProxyFactory proxy = new ProxyFactory(context.getBean(IVoucherOrderService.class));
        proxy.addAdvice((org.aopalliance.intercept.MethodInterceptor) invocation -> {
            Object result = invocation.proceed();
            if (result == IVoucherOrderService.Creation.CREATED) {
                Files.createFile(runFile("committed"));
                new CountDownLatch(1).await(90,TimeUnit.SECONDS);
            }
            return result;
        });
        ReflectionTestUtils.setField(test.listener,"orders",proxy.getProxy());
        test.container.start();
        Thread.sleep(100000);
    }

    void beforeSend(long voucher) throws Exception {
        long before = offset();
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),
                "reserve",Long.toString(voucher)).redirectErrorStream(true).redirectOutput(runFile("reserve.log").toFile()).start();
        try {
            for (int i=0;i<350 && child.isAlive() && !Files.exists(runFile("reserved"));i++) Thread.sleep(200);
            assertTrue(Files.exists(runFile("reserved")));
            check(voucher,0);
            assertEquals(1L,activity.inspect(voucher).get("stockGap"));
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
        System.out.println("T05 before recovery order=850001 db=0 gap=1 offset="+before);
        String raw = ((java.util.Map<?,?>)activity.inspect(voucher).get("seckill:records:"+voucher)).get("850001").toString();
        assertEquals("PENDING",((java.util.Map<?,?>)activity.inspect(voucher).get("seckill:delivery:"+voucher)).get("850001"));
        Map<String,Object> options=new HashMap<>();
        options.put("hmdp.recovery.voucher",voucher);
        options.put("hmdp.recovery.enabled",true);
        container.start();
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource("timerTest",options));
        try {
            advanced(before);
            ConsumerRecord<String,String> recovered=read(TOPIC,(int)before+1).get((int)before);
            JsonNode event=listener.validate(recovered.key(),recovered.value());
            assertEquals("850001",recovered.key());
            assertEquals(raw,event.get("userId").asText()+":"+event.get("voucherId").asText()+":"+event.get("acceptedAt").asText());
            System.out.println("T05 timer recovered original tuple at "+before+" committed="+offset());
            check(voucher,1);
        } finally {
            context.getEnvironment().getPropertySources().remove("timerTest");
            container.stop();
        }
    }

    void restart(long voucher) throws Exception {
        long sent = send("840002",reserve(voucher,840002));
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),"crash")
                .redirectErrorStream(true).redirectOutput(runFile("child.log").toFile()).start();
        try {
            for (int i=0;i<350 && child.isAlive() && !Files.exists(runFile("committed"));i++) Thread.sleep(200);
            assertTrue(Files.exists(runFile("committed")),"child failed to commit");
            check(voucher,1);
            assertEquals(sent,offset());
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
        container.start();
        advanced(sent);
        check(voucher,1);
        assertEquals(0L,activity.inspect(voucher).get("stockGap"));
        assertTrue(((Set<?>)activity.inspect(voucher).get("seckill:created:" + voucher)).size() == 2);
        System.out.printf("T04 crash partition=0 offset=%d restarted=%d orders=1 stock=4%n",sent,offset());
    }
}
