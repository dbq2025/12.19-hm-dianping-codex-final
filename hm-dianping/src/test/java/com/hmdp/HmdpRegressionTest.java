package com.hmdp;

import com.hmdp.service.impl.OrderRefunds;

import com.hmdp.entity.Voucher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.test.util.ReflectionTestUtils;
import com.hmdp.service.impl.SeckillActivity;
import com.hmdp.service.impl.SeckillRecovery;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import com.hmdp.service.IVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.redisson.Redisson;
import org.redisson.config.Config;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.ResourceAccessException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.*;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;

import static com.hmdp.utils.RedisConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/** Entry point selected by regression/Test-Hmdp.ps1, with real HTTP and isolated dependencies. */
public final class HmdpRegressionTest {
    private static final String BASE_URL = "http://127.0.0.1:18081";
    private static final int REDIS_PORT = 16379;
    private static final String SHOP_CATEGORY = "/shop/of/type?typeId=1&current=1";
    private static final String EMPTY_STOCK = "库存不足";

    private final TestRestTemplate http = client(40000);
    private final TestRestTemplate recoveryHttp = client(2000);
    private final ObjectMapper json = new ObjectMapper();
    private final StringRedisTemplate redis;
    private final JdbcTemplate database;
    private final SeckillOrderRegression orders;
    private final SeckillActivity activity;
    private long outageId;
    private Account merchant, secondMerchant;
    private final ConfigurableApplicationContext context;
    private volatile String sendFault = "";
    private final List<String> sends = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final KafkaListenerEndpointRegistry listeners;
    private final IVoucherService vouchers;
    private final TransactionTemplate transaction;
    private final String project;
    private int passed;
    private int failed;

    private HmdpRegressionTest(ConfigurableApplicationContext context, String project) {
        this.project = project;
        this.context = context;
        activity = context.getBean(SeckillActivity.class);
        IVoucherOrderService service = context.getBean(IVoucherOrderService.class);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String,Object> original = (KafkaTemplate<String,Object>) ReflectionTestUtils.getField(service,"kafkaTemplate");
        ReflectionTestUtils.setField(service,"kafkaTemplate",new KafkaTemplate<String,Object>(original.getProducerFactory()) {
            @Override
            public ListenableFuture<SendResult<String,Object>> send(String topic, String key, Object data) {
                sends.add(data.toString());
                if ("hold".equals(sendFault)) {
                    try { Thread.sleep(90000); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                    throw new IllegalStateException("abandoned before broker send");
                }
                if ("sync".equals(sendFault)) throw new IllegalStateException("injected");
                if ("async".equals(sendFault)) {
                    org.springframework.util.concurrent.SettableListenableFuture<SendResult<String,Object>> failed =
                            new org.springframework.util.concurrent.SettableListenableFuture<>();
                    failed.setException(new IllegalStateException("injected"));
                    return failed;
                }
                return original.send(topic,key,data);
            }
        });
        redis = context.getBean(StringRedisTemplate.class);
        database = context.getBean(JdbcTemplate.class);
        orders = new SeckillOrderRegression(database, context.getBean(IVoucherOrderService.class));
        listeners = context.getBeanProvider(KafkaListenerEndpointRegistry.class).getIfAvailable();
        vouchers = context.getBean(IVoucherService.class);
        transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
    }

    public static void main(String[] args) throws InterruptedException {
        String project = System.getenv("HMDP_REGRESSION_PROJECT");
        String mode = System.getenv("HMDP_REGRESSION_MODE");
        String runDirectory = System.getenv("HMDP_REGRESSION_RUN_DIR");
        if (project == null || !project.matches("hmdp-regression-[0-9]{17}-[0-9]+")
                || runDirectory == null || !("test".equals(mode) || "serve".equals(mode))) {
            throw new IllegalStateException("Launch with regression/Test-Hmdp.ps1");
        }

        if ("1".equals(System.getenv("HMDP_REGRESSION_DEMO"))) {
            System.setProperty("hmdp.payment.seconds", "120");
        }
        SpringApplication application = new SpringApplication(HmDianPingApplication.class);
        application.addInitializers(context -> context.addBeanFactoryPostProcessor(factory -> {
            AbstractBeanDefinition definition = (AbstractBeanDefinition) factory.getBeanDefinition("redissonClient");
            definition.setInstanceSupplier(() -> {
                Config config = new Config();
                config.useSingleServer().setAddress("redis://127.0.0.1:" + REDIS_PORT);
                return Redisson.create(config);
            });
        }));
        ConfigurableApplicationContext context = application.run(
                "--server.address=127.0.0.1",
                "--hmdp.demo.enabled=true", "--hmdp.upload.root=" + runDirectory + "/imgs",
                "--server.port=" + (args.length == 0 ? "18081" : ("cache12".equals(args[0]) || "limit13".equals(args[0])) ? "18082" : "0"),
                "--hmdp.cache.voucher-list.mode=" + (args.length > 0 && "cache12".equals(args[0]) ? "caffeine" : "mysql"),
                "--hmdp.seckill.consume=false",
                "--hmdp.limiter.shop.limit=5", "--hmdp.limiter.code.limit=" + (args.length>0 && "limit13".equals(args[0]) ? "3" : "10000"),
                "--hmdp.limiter.user.limit=" + ("1".equals(System.getenv("HMDP_BENCHMARK")) || args.length>0 && "limit13".equals(args[0]) ? "5" : "10000"),
                "--hmdp.limiter.activity.limit=" + (args.length>0 && "limit13".equals(args[0]) ? "8" : "2000"),
                "--hmdp.limiter.activity.window-ms=" + (args.length>0 && "limit13".equals(args[0]) ? "5000" : "1000"),
                "--hmdp.observation.interval-ms=" + (args.length>0 && "limit13".equals(args[0]) ? "1000" : "10000"),
                "--hmdp.recovery.enabled=false","--hmdp.payment.jobs="+("serve".equals(mode) || args.length>0 && "scan09".equals(args[0])),
                "--hmdp.recovery.delay=300","--hmdp.recovery.interval=150","--hmdp.recovery.batch=2",
                "--spring.datasource.url=jdbc:mysql://127.0.0.1:13307/hmdp?serverTimezone=UTC&useSSL=false&allowPublicKeyRetrieval=true",
                "--spring.datasource.username=hmdp",
                "--spring.datasource.hikari.connection-init-sql=SET SESSION innodb_lock_wait_timeout=2",
                "--spring.datasource.password=regression-local-only",
                "--spring.redis.host=127.0.0.1",
                "--spring.redis.port=" + REDIS_PORT,
                "--spring.kafka.bootstrap-servers=127.0.0.1:19092",
                "--logging.level.com.hmdp=INFO"
        );
        try (ConfigurableApplicationContext running = context) {
            assertEquals("127.0.0.1:19092",context.getEnvironment().getProperty("spring.kafka.bootstrap-servers"));
            if (args.length==0 || "cache12".equals(args[0])) {
                context.getBean(org.apache.ibatis.session.SqlSessionFactory.class).getConfiguration()
                        .addInterceptor(new CacheSqlCounter(context.getBean(StringRedisTemplate.class)));
            }
            if (args.length > 0 && "limit13".equals(args[0])) { Thread.sleep(90000); return; }
            if (args.length > 0 && "cache12".equals(args[0])) {
                CacheSqlCounter.enabled=true;
                Path command=Paths.get(runDirectory,"cache12-fault");
                long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
                while(!Files.exists(command) && System.nanoTime()<until) Thread.sleep(100);
                if(Files.exists(command)) {
                    StringRedisTemplate cacheRedis=context.getBean(StringRedisTemplate.class);
                    JdbcTemplate db=context.getBean(JdbcTemplate.class);
                    PlatformTransactionManager manager=context.getBean(PlatformTransactionManager.class);
                    com.hmdp.utils.CacheClient broken=new com.hmdp.utils.CacheClient(cacheRedis) {
                        @Override public void invalidate(String key) {throw new IllegalStateException("injected");}
                    };
                    com.hmdp.service.cache.CacheInvalidation failing=new com.hmdp.service.cache.CacheInvalidation(
                            db,broken,context.getBean(com.hmdp.service.cache.VoucherListCacheService.class),manager);
                    new TransactionTemplate(manager).executeWithoutResult(tx->{
                        assertEquals(1,db.update("UPDATE tb_shop SET name='T12 committed after failure' WHERE id=1"));
                        failing.record(CACHE_SHOP_KEY,1);
                    });
                    assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM tb_cache_invalidation WHERE shop_id=1 "+
                            "AND cache_prefix=? AND attempts=1",Integer.class,CACHE_SHOP_KEY).intValue());
                    assertTrue(Boolean.TRUE.equals(cacheRedis.hasKey(CACHE_SHOP_KEY+1)));
                    System.out.println("T12 committed failure persisted; terminating writer");
                    System.out.flush();
                    Runtime.getRuntime().halt(0);
                }
                return;
            }
            if (args.length>0 && "reconcile".equals(args[0]) && "test".equals(mode)) {
                System.out.println(context.getBean(SeckillRecovery.class).command(java.util.Arrays.copyOfRange(args,1,args.length)));
                return;
            }
            if (args.length==2 && "return09".equals(args[0]) && "test".equals(mode)) {
                new TransactionTemplate(context.getBean(PlatformTransactionManager.class)).executeWithoutResult(tx->{
                    context.getBean(com.hmdp.service.impl.OrderJobs.class).restore(Long.parseLong(args[1]));
                    try {Thread.sleep(90000);} catch (InterruptedException e) {throw new IllegalStateException(e);}
                });
                return;
            }
            if (args.length==2 && "scan09".equals(args[0]) && "test".equals(mode)) {
                Thread.sleep(90000);
                return;
            }
            if (args.length == 2 && "claim".equals(args[0]) && "test".equals(mode)) {
                new HmdpRegressionTest(context,project).sendFault="hold";
                context.getBean(SeckillRecovery.class).command(args[1],"repair","853000","claim");
                return;
            }
            if (args.length == 2 && "terminate".equals(args[0]) && "test".equals(mode)) {
                context.getBean(com.hmdp.service.impl.SeckillOrderTransaction.class)
                        .terminate(order(Long.parseLong(args[1]),852001,81001),"interrupted");
                Thread.sleep(90000);
                return;
            }
            if (args.length == 2 && "reserve".equals(args[0]) && "test".equals(mode)) {
                String result = context.getBean(com.hmdp.service.impl.SeckillActivity.class)
                        .reserve(Long.parseLong(args[1]),81001,850001);
                assertTrue(result.startsWith("NEW:"));
                try { Files.createFile(Paths.get(runDirectory,"reserved")); } catch (java.io.IOException e) { throw new IllegalStateException(e); }
                Thread.sleep(90000);
                return;
            }
            if (args.length == 1 && "crash".equals(args[0]) && "test".equals(mode)) {
                KafkaRegression.child(context);
                return;
            }
            if (args.length!=0) throw new IllegalArgumentException("Unknown regression command");
            if ("serve".equals(mode)) {
                Path stopSignal = Paths.get(runDirectory, "stop");
                boolean demo = "1".equals(System.getenv("HMDP_REGRESSION_DEMO"));
                org.springframework.kafka.listener.MessageListenerContainer demoListener = null;
                if (demo) {
                    JdbcTemplate db = context.getBean(JdbcTemplate.class);
                    for (int number : new int[]{181, 182}) {
                        db.update("INSERT INTO tb_user(phone,nick_name) VALUES (?,?)", phone(number), "T14 demo merchant " + number);
                        db.update("INSERT INTO tb_shop_merchant(user_id,shop_id) SELECT id,? FROM tb_user WHERE phone=?",
                                number == 181 ? 1 : 2, phone(number));
                    }
                    demoListener = context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("seckill-v1");
                    System.out.println("T14 demo ready: two isolated merchants; create consume file to start the Kafka listener");
                }
                Path consumeSignal = Paths.get(runDirectory, "consume");
                while (!Files.exists(stopSignal)) {
                    if (demoListener != null) {
                        if (Files.exists(consumeSignal) && !demoListener.isRunning()) demoListener.start();
                        if (!Files.exists(consumeSignal) && demoListener.isRunning()) demoListener.stop();
                    }
                    Thread.sleep(250);
                }
            } else {
                new HmdpRegressionTest(running, project).run();
            }
        }
    }

    private static TestRestTemplate client(int timeout) {
        TestRestTemplate template = new TestRestTemplate();
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(2000);
        requestFactory.setReadTimeout(timeout);
        template.getRestTemplate().setRequestFactory(requestFactory);
        return template;
    }

    private void run() {
        if ("1".equals(System.getenv("HMDP_BENCHMARK"))) {
            verify("T14 cache comparison", this::benchmarkCache);
            if (failed == 0) verify("T14 seckill benchmark", this::benchmarkSeckill);
            System.out.printf("REGRESSION TOTAL: %d passed, %d failed%n", passed, failed);
            if (failed != 0) throw new AssertionError("T14 benchmark failed");
            return;
        }
        if ("1".equals(System.getenv("HMDP_CACHE_ONLY"))) {
            verify("T12 isolated merchant fixture",()->{
                merchant=login(181);
                database.update("INSERT INTO tb_shop_merchant VALUES (?,1)",merchant.id);
            });
            if(failed!=0) throw new AssertionError("T12 fixture failed");
            verify("T12 targeted retry, transaction rollback and scope",this::cache12Retries);
            System.out.printf("REGRESSION TOTAL: %d passed, %d failed%n", passed, failed);
            if(failed!=0) throw new AssertionError("T12 targeted regression failed");
            return;
        }
        verify("T14 fresh Compose schema before migration tests", () -> {
            assertEquals(9, num("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() " +
                    "AND table_name IN ('tb_seckill_order_result','tb_shop_merchant','tb_blog_upload','tb_order_return'," +
                    "'tb_mock_payment','tb_order_redemption','tb_order_refund','tb_blog_like','tb_cache_invalidation')"));
            assertEquals(1, num("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() " +
                    "AND table_name='tb_seckill_voucher' AND column_name='init_state'"));
            assertEquals(2, num("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() " +
                    "AND table_name='tb_voucher_order' AND column_name IN ('regular_request_id','close_reason')"));
        });
        verify("login, code expiry, token refresh and session isolation", this::loginAndSession);
        verify("T07 code and logout", this::sessions);
        verify("daily sign-in and streak", this::signIn);
        verify("shop categories, search, cache hit and update invalidation", this::shopCache);
        verify("nearby shops and pagination", this::nearbyShops);
        verify("category sliding window limit and recovery", this::rateLimit);
        verify("T13 same millisecond and atomic quotas", this::limit13);
        verify("T13 source isolation and missing script result", this::sources13);
        verify("hot blogs, text publication, detail and likes", this::blogs);
        verify("follow, common follows and unfollow", this::follows);
        verify("T11 comments, likes and concurrency", this::community);
        verify("T11 rollback and feed repair", this::rollback11);
        verify("T11 migration and conflict", this::migration11);
        verify("T11 GEO movement", this::movement11);
        verify("feed cursor across equal timestamps", this::feed);
        verify("active regular voucher in shop listing", this::regularVoucher);
        verify("T03 migration", this::migrateActivity);
        verify("T07 merchant scope", this::merchantScope);
        verify("T09 migration",this::migration09);
        verify("T10 migration",this::migration10);
        verify("T08 migration", this::migration08);
        verify("T08 cache and availability", this::cache08);
        verify("T08 rollback and off shelf", this::race08);
        verify("T12 fenced cache rebuild and rollback", this::cache12Rebuild);
        verify("T12 dual JVM and persistent retry", this::cache12Instances);
        verify("T12 targeted retry, transaction rollback and scope",this::cache12Retries);
        verify("T07 upload ownership", this::uploads);
        verify("T02 migration and historical orders", orders::migration);
        verify("T02 replay, identity conflicts and termination", orders::replay);
        verify("T02 concurrent single purchase and oversell protection", orders::competition);
        verify("T02 rollback and lock timeout recovery", orders::rollback);
        if (failed != 0) throw new AssertionError("Prerequisites failed");
        verify("T04 start", () -> {
            org.springframework.kafka.listener.MessageListenerContainer listener = listeners.getListenerContainer("seckill-v1");
            listener.start();
            await(() -> listener.getAssignedPartitions() != null && !listener.getAssignedPartitions().isEmpty(),30);
        });
        if (failed != 0) throw new AssertionError("No listener");
        verify("seckill reservations match MySQL orders and stock", this::seckillPersistence);
        // The V1 probe above reads Kafka from offset zero. Only publish other orders afterwards.
        verify("T13 real HTTP quotas and observation", this::http13);
        verify("T08 orders", this::orders08);
        verify("T09 payment and close",this::race09);
        verify("T09 deadline and mock notifications",this::time09);
        verify("T09 stock return and crash",this::returns09);
        verify("T09 paged expiration and restart",this::pages09);
        verify("T10 permissions and validity",this::permissions10);
        verify("T10 concurrent refund and redemption",this::race10);
        verify("T10 retry and restart",this::recovery10);
        verify("T10 expiry while locked",this::wait10);
        verify("T04 sends, pause, duplicate and replay", this::sendAndPause);
        if ("1".equals(System.getenv("HMDP_BROWSER_TEST"))) {
            verify("T06 browser A5 and T07 session and upload", this::browserOrders);
        }
        verify("T04 isolation and rollback", () -> new KafkaRegression(context).isolation(addVoucher("T04 quarantine")));
        listeners.getListenerContainer("seckill-v1").stop();
        verify("T04 crash before offset commit", () -> new KafkaRegression(context).restart(addVoucher("T04 restart")));
        listeners.getListenerContainer("seckill-v1").stop();
        verify("T05 crash before send", () -> new KafkaRegression(context).beforeSend(addVoucher("T05 crash")));
        verify("T05 paused broker", () -> pausedBroker(addVoucher("T05 broker")));
        verify("T05 retry budget and report", () -> retries(addVoucher("T05 retries")));
        verify("T05 abandoned claim", () -> abandoned(addVoucher("T05 lease")));
        verify("T05 termination and race", () -> termination(addVoucher("T05 termination")));
        verify("new seckill voucher list and Redis stock initialization", this::newVoucher);
        verify("20 clients, 5 reservations and Redis duplicate replay", this::seckill);

        verify("T03 initialization interruptions and close race", this::interruptActivity);
        verify("T03 bounds and shutdown", this::bounds);
        verify("T03 duplicate and missing keys", this::duplicates);
        verify("T06 long ID and owner isolation", this::orderView);
        verify("T06 termination, retry and pagination", this::orderPages);
        verify("Redis interruption and recovery", this::redisRecovery);
        verify("MySQL interruption and recovery", this::mysqlRecovery);
        System.out.printf("REGRESSION TOTAL: %d passed, %d failed%n", passed, failed);
        if (failed > 0) {
            throw new AssertionError("Regression failures: " + failed);
        }
    }

    private void benchmarkCache() throws Exception {
        BenchmarkSqlCounter counter = new BenchmarkSqlCounter();
        context.getBean(org.apache.ibatis.session.SqlSessionFactory.class).getConfiguration().addInterceptor(counter);
        com.hmdp.config.VoucherCacheProperties config = context.getBean(com.hmdp.config.VoucherCacheProperties.class);
        com.hmdp.service.cache.VoucherListCacheService cache =
                context.getBean(com.hmdp.service.cache.VoucherListCacheService.class);
        String path = "/voucher/list/1";
        JsonNode expected = get(path, null);
        assertTrue(expected.isArray() && expected.size() > 0, "Benchmark requires a nonempty fixture");
        String[] modes = {"mysql", "redis", "caffeine"};
        List<Map<String, Object>> windows = new ArrayList<>();
        ExecutorService workers = Executors.newFixedThreadPool(16);
        try {
            for (String mode : modes) {
                config.setMode(mode);
                for (int i = 0; i < 30; i++) assertEquals(expected, get(path, null));
            }
            for (int round = 0; round < 3; round++) {
                for (int offset = 0; offset < modes.length; offset++) {
                    String mode = modes[(round + offset) % modes.length];
                    config.setMode(mode);
                    cache.invalidateLocal(1L);
                    context.getBean(com.hmdp.utils.CacheClient.class).invalidate(CACHE_VOUCHER_LIST_KEY + 1);
                    windows.add(cacheWindow(workers, counter, expected, path, mode, round + 1, "cold"));
                    assertEquals(expected, get(path, null));
                    windows.add(cacheWindow(workers, counter, expected, path, mode, round + 1, "warm"));
                }
            }
        } finally {
            workers.shutdownNow();
            config.setMode("mysql");
            writeBenchmark("t14-cache.json", windows);
        }
        assertEquals(18, windows.size());
        for (Map<String, Object> window : windows) {
            assertEquals(0, window.get("failures"), window.toString());
            long queries = ((Number) window.get("sqlQueries")).longValue();
            int total = ((Number) window.get("requests")).intValue();
            assertTrue(total >= 16);
            assertEquals("mysql".equals(window.get("mode")) ? total :
                    "cold".equals(window.get("phase")) ? 1 : 0, queries);
        }
    }

    private Map<String, Object> cacheWindow(ExecutorService workers, BenchmarkSqlCounter counter,
                                               JsonNode expected, String path, String mode, int round,
                                               String phase) throws Exception {
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
        List<Long> first = Collections.synchronizedList(new ArrayList<>());
        java.util.concurrent.atomic.AtomicInteger failures = new java.util.concurrent.atomic.AtomicInteger();
        List<Future<?>> tasks = new ArrayList<>();
        java.util.concurrent.CountDownLatch gate = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(16);
        java.util.concurrent.atomic.AtomicLong started = new java.util.concurrent.atomic.AtomicLong();
        counter.queries.set(0);
        for (int i = 0; i < 16; i++) {
            tasks.add(workers.submit(() -> {
                ready.countDown();
                gate.await();
                boolean initialRequest = true;
                while (System.nanoTime() - started.get() < TimeUnit.SECONDS.toNanos(2)) {
                    long begin = System.nanoTime();
                    try {
                        if (!expected.equals(get(path, null))) failures.incrementAndGet();
                    } catch (Exception | AssertionError failure) {
                        failures.incrementAndGet();
                    }
                    long micros = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - begin);
                    latencies.add(micros);
                    if (initialRequest) first.add(micros);
                    initialRequest = false;
                }
                return null;
            }));
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        started.set(System.nanoTime());
        gate.countDown();
        for (Future<?> task : tasks) task.get(45, TimeUnit.SECONDS);
        double seconds = (System.nanoTime() - started.get()) / 1e9;
        long queries = counter.queries.get();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("mode", mode);
        result.put("round", round);
        result.put("phase", phase);
        result.put("concurrency", 16);
        result.put("seconds", seconds);
        result.put("requests", latencies.size());
        result.put("failures", failures.get());
        result.put("successPerSecond", (latencies.size() - failures.get()) / seconds);
        result.put("sqlQueries", queries);
        result.put("effectiveCacheHitRate", 1.0 - (double) queries / latencies.size());
        result.put("p95Micros", percentile(latencies, .95));
        result.put("p99Micros", percentile(latencies, .99));
        result.put("firstRequestMicros", first);
        result.put("latenciesMicros", latencies);
        System.out.printf("T14_CACHE %s round=%d %s requests=%d failures=%d SQL=%d P95us=%d P99us=%d%n",
                mode, round, phase, latencies.size(), failures.get(), queries,
                percentile(latencies, .95), percentile(latencies, .99));
        return result;
    }

    private static long percentile(List<Long> values, double fraction) {
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        return sorted.isEmpty() ? -1 : sorted.get((int) Math.ceil(sorted.size() * fraction) - 1);
    }

    private void writeBenchmark(String name, Object value) throws Exception {
        json.writerWithDefaultPrettyPrinter().writeValue(
                Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"), name).toFile(), value);
    }

    private void benchmarkSeckill() throws Exception {
        merchant = login(181);
        database.update("INSERT INTO tb_shop_merchant VALUES (?,1)", merchant.id);
        org.springframework.kafka.listener.MessageListenerContainer listener = listeners.getListenerContainer("seckill-v1");
        listener.start();
        await(() -> listener.getAssignedPartitions() != null && !listener.getAssignedPartitions().isEmpty(), 30);
        long warm = addVoucher("T14 producer warmup");
        Account warmUser = login(180);
        long warmOrder = success(reserve(warm, warmUser)).asLong();
        await(() -> num("SELECT COUNT(*) FROM tb_seckill_order_result WHERE order_id=? AND result='CREATED'", warmOrder) == 1, 30);
        long voucher = success(request(HttpMethod.POST, "/voucher/seckill", merchant,
                voucherBody("T14 benchmark").put("stock", 48))).asLong();
        List<Account> clients = new ArrayList<>();
        for (int i = 200; i < 296; i++) clients.add(login(i));
        assertEquals(96, clients.stream().map(a -> a.id).distinct().count());
        ExecutorService workers = Executors.newFixedThreadPool(32);
        List<Callable<Map<String, Object>>> calls = new ArrayList<>();
        for (Account account : clients) {
            calls.add(() -> {
                long begin = System.nanoTime();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("userId", account.id);
                try {
                    ResponseEntity<JsonNode> response = reserve(voucher, account);
                    row.put("http", response.getStatusCodeValue());
                    JsonNode body = response.getBody();
                    if (response.getStatusCodeValue() == 200 && body != null && body.path("success").asBoolean()) {
                        row.put("outcome", "accepted");
                        row.put("orderId", body.path("data").asText());
                    } else if (body != null && EMPTY_STOCK.equals(body.path("errorMsg").asText())) {
                        row.put("outcome", "soldOut");
                    } else {
                        row.put("outcome", response.getStatusCodeValue() == 429 ? "limited" : "error");
                    }
                } catch (Exception failure) {
                    row.put("outcome", "error");
                }
                row.put("latencyMicros", TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - begin));
                return row;
            });
        }
        List<Map<String, Object>> samples = new ArrayList<>();
        long start = System.nanoTime();
        double requestSeconds;
        try {
            List<Future<Map<String, Object>>> results = workers.invokeAll(calls, 45, TimeUnit.SECONDS);
            requestSeconds = (System.nanoTime() - start) / 1e9;
            for (Future<Map<String, Object>> future : results) {
                samples.add(future.get());
            }
        } finally {
            workers.shutdownNow();
            writeBenchmark("t14-seckill-requests.json", samples);
        }
        Map<Long, Long> accepted = new LinkedHashMap<>();
        List<Long> acceptedLatencies = new ArrayList<>();
        Map<String, Long> outcomes = new TreeMap<>();
        for (Map<String, Object> sample : samples) {
            String outcome = sample.get("outcome").toString();
            outcomes.merge(outcome, 1L, Long::sum);
            if ("accepted".equals(outcome)) {
                assertNull(accepted.put(Long.parseLong(sample.get("orderId").toString()), (Long) sample.get("userId")));
                acceptedLatencies.add((Long) sample.get("latencyMicros"));
            }
        }
        await(() -> num("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=? AND result='CREATED'", voucher) == accepted.size(), 30);
        assertPersisted(voucher, accepted);
        await(() -> redis.opsForZSet().size("seckill:created:" + voucher) == accepted.size() + 1L, 10);
        double settledSeconds = (System.nanoTime() - start) / 1e9;
        for (Map.Entry<Long, Long> entry : accepted.entrySet()) {
            assertEquals(1, num("SELECT COUNT(*) FROM tb_seckill_order_result WHERE order_id=? AND user_id=? AND voucher_id=? AND result='CREATED'",
                    entry.getKey(), entry.getValue(), voucher));
            assertEquals(entry.getKey().toString(), redis.opsForHash().get("seckill:buyers:" + voucher, entry.getValue().toString()));
        }
        int dbStock = num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?", voucher);
        int redisStock = Integer.parseInt(redis.opsForValue().get(SECKILL_STOCK_KEY + voucher));
        assertEquals(0, dbStock);
        assertEquals(dbStock, redisStock);
        assertEquals(49L, redis.opsForHash().size("seckill:buyers:" + voucher).longValue());
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("voucherId", voucher);
        report.put("outcomes", outcomes);
        report.put("requestSeconds", requestSeconds);
        report.put("settledSeconds", settledSeconds);
        report.put("acceptedPerSecond", accepted.size() / requestSeconds);
        report.put("settledPerSecond", accepted.size() / settledSeconds);
        report.put("acceptedP95Micros", percentile(acceptedLatencies, .95));
        report.put("acceptedP99Micros", percentile(acceptedLatencies, .99));
        report.put("mysqlStock", dbStock);
        report.put("redisStock", redisStock);
        report.put("acceptedOrderToUser", accepted);
        writeBenchmark("t14-seckill.json", report);
        assertEquals(48, accepted.size());
        assertEquals(48L, outcomes.getOrDefault("soldOut", 0L).longValue());
        assertEquals(2, outcomes.size(), outcomes.toString());
    }

    private void verify(String name, Scenario scenario) {
        try {
            scenario.run();
            passed++;
            System.out.println("REGRESSION PASS: " + name);
        } catch (AssertionError | Exception failure) {
            failed++;
            System.out.println("REGRESSION FAIL: " + name);
            failure.printStackTrace(System.out);
        }
    }

    private List<ResponseEntity<JsonNode>> tenRequests(Callable<ResponseEntity<JsonNode>> action) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(10);
        try {
            List<ResponseEntity<JsonNode>> results = new ArrayList<>();
            for (Future<ResponseEntity<JsonNode>> result : pool.invokeAll(java.util.Collections.nCopies(10, action))) {
                results.add(result.get());
            }
            return results;
        } finally { pool.shutdownNow(); }
    }

    private void sessions() throws Exception {
        assertFalse(new com.hmdp.service.impl.UserServiceImpl().sendCode(phone(183),null).getSuccess());
        String phone = phone(183);
        List<ResponseEntity<JsonNode>> issued = tenRequests(() -> request(HttpMethod.POST,"/user/code?phone="+phone,null,null));
        assertEquals(9, issued.stream().filter(r -> r.getStatusCodeValue()==429).count());
        assertEquals(1, issued.stream().filter(r -> r.getStatusCodeValue()==200 && r.getBody().path("success").asBoolean()).count());
        assertTrue(redis.getExpire(LOGIN_COOLDOWN_KEY+phone) > 50);
        String code = redis.opsForValue().get(LOGIN_CODE_KEY+phone);
        assertNotNull(code);
        expectFailure(request(HttpMethod.POST,"/user/login",null,loginBody(phone,"wrong")), "验证码错误");
        List<ResponseEntity<JsonNode>> results = tenRequests(() -> request(HttpMethod.POST,"/user/login",null,loginBody(phone,code)));
        assertEquals(1,results.stream().filter(r -> r.getBody().path("success").asBoolean()).count());
        assertEquals(9,results.stream().filter(r -> r.getBody().path("errorMsg").asText().contains("验证码错误")).count());
        assertFalse(redis.hasKey(LOGIN_CODE_KEY+phone));
        expectFailure(request(HttpMethod.POST,"/user/login",null,loginBody(phone,code)), "验证码错误");
        Account another = login(181);
        String key = LOGIN_USER_KEY + another.token;
        redis.expire(key,20,TimeUnit.SECONDS);
        get("/shop/1",another);
        assertTrue(redis.getExpire(key)>1700);
        success(request(HttpMethod.POST,"/user/logout",another,null));
        assertFalse(redis.hasKey(key));
        for (String path : new String[]{"/user/me","/voucher-order/mine"}) {
            assertEquals(401, request(HttpMethod.GET,path,another,null).getStatusCodeValue());
        }
        assertEquals(401,request(HttpMethod.POST,"/user/logout",another,null).getStatusCodeValue());
        assertEquals(401,request(HttpMethod.PUT,"/shop",another,json.createObjectNode().put("id",1)).getStatusCodeValue());
        assertEquals(merchant.id,get("/user/me",merchant).path("id").asLong());
        String replace = phone(184);
        sendCode(replace);
        redis.opsForValue().set(LOGIN_CODE_KEY+replace,"expired",120,TimeUnit.SECONDS);
        redis.expire(LOGIN_COOLDOWN_KEY+replace,1,TimeUnit.MILLISECONDS);
        await(() -> !redis.hasKey(LOGIN_COOLDOWN_KEY+replace),3);
        sendCode(replace);
        expectFailure(request(HttpMethod.POST,"/user/login",null,loginBody(replace,"expired")), "验证码错误");
    }

    private void merchantScope() {
        Account a = login(185), b = login(186);
        for (int shop : new int[]{1,2}) {
            Account owner = shop==1 ? merchant : secondMerchant;
            Account other = shop==1 ? secondMerchant : merchant;
            String key = CACHE_SHOP_KEY + shop;
            String name = get("/shop/"+shop,null).path("name").asText();
            String cached = redis.opsForValue().get(key);
            int count = database.queryForObject("SELECT COUNT(*) FROM tb_voucher",Integer.class);
            int activities = database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher",Integer.class);
            java.util.Set<String> keys = redis.keys("seckill:*");
            ObjectNode changes = json.createObjectNode().put("id",shop).put("name","blocked");
            for (Account actor : new Account[]{null,a,b,other}) {
                int denied = actor==null ? 401 : 403;
                assertEquals(denied, request(HttpMethod.PUT,"/shop",actor,changes).getStatusCodeValue());
                for (String path : new String[]{"/voucher","/voucher/seckill"}) {
                    assertEquals(denied, request(HttpMethod.POST,path,actor,voucherBody("blocked").put("shopId",shop)
                            .put("type",path.equals("/voucher")?0:1)).getStatusCodeValue());
                }
            }
            assertEquals(403,request(HttpMethod.POST,"/shop",owner,changes).getStatusCodeValue());
            assertEquals(name,database.queryForObject("SELECT name FROM tb_shop WHERE id=?",String.class,shop));
            assertEquals(cached,redis.opsForValue().get(key));
            assertEquals(count,database.queryForObject("SELECT COUNT(*) FROM tb_voucher",Integer.class).intValue());
            assertEquals(activities,database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher",Integer.class).intValue());
            assertEquals(keys,redis.keys("seckill:*"));
            int score = database.queryForObject("SELECT score FROM tb_shop WHERE id=?",Integer.class,shop);
            success(request(HttpMethod.PUT,"/shop",owner,changes.put("name",name).put("score",999)));
            assertEquals(score,database.queryForObject("SELECT score FROM tb_shop WHERE id=?",Integer.class,shop).intValue());
            long normal = success(request(HttpMethod.POST,"/voucher",owner,normal(shop,"T07 normal"))).asLong();
            assertEquals(shop,database.queryForObject("SELECT shop_id FROM tb_voucher WHERE id=? AND type=0",Integer.class,normal).intValue());
            long sale = success(request(HttpMethod.POST,"/voucher/seckill",owner,voucherBody("T07 sale").put("shopId",shop))).asLong();
            assertEquals("5",redis.opsForValue().get(SECKILL_STOCK_KEY+sale));
        }
        assertEquals(400,request(HttpMethod.POST,"/voucher",merchant,voucherBody("owner").put("type",0).put("ownerId",a.id)).getStatusCodeValue());
        expectFailure(request(HttpMethod.POST,"/voucher",merchant,voucherBody("wrong type")),"普通券类型错误");
        expectFailure(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("id").put("id",1)),"不能指定系统字段");
        database.update("DELETE FROM tb_shop_merchant WHERE user_id=?",secondMerchant.id);
        assertEquals(403,request(HttpMethod.POST,"/voucher/seckill",secondMerchant,voucherBody("revoked").put("shopId",2)).getStatusCodeValue());
    }

    private ResponseEntity<JsonNode> upload(Account actor, byte[] data) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(org.springframework.http.MediaType.MULTIPART_FORM_DATA);
        if (actor != null) headers.set("authorization",actor.token);
        org.springframework.util.LinkedMultiValueMap<String,Object> body = new org.springframework.util.LinkedMultiValueMap<>();
        body.add("file",new org.springframework.core.io.ByteArrayResource(data) {
            public String getFilename() { return "example.png"; }
        });
        return http.exchange(BASE_URL+"/upload/blog",HttpMethod.POST,new HttpEntity<>(body,headers),JsonNode.class);
    }

    private void uploads() throws Exception {
        Account a = login(187), b = login(188);
        String delete = "/upload/blog/delete?name=";
        java.io.ByteArrayOutputStream png = new java.io.ByteArrayOutputStream();
        javax.imageio.ImageIO.write(new java.awt.image.BufferedImage(2,2,1),"png",png);
        assertEquals(401,upload(null,png.toByteArray()).getStatusCodeValue());
        java.io.ByteArrayOutputStream jpeg = new java.io.ByteArrayOutputStream();
        javax.imageio.ImageIO.write(new java.awt.image.BufferedImage(3,3,1),"jpg",jpeg);
        String actualJpeg = success(upload(a,jpeg.toByteArray())).asText();
        assertTrue(actualJpeg.endsWith(".jpg"));
        success(request(HttpMethod.DELETE,delete+actualJpeg,a,null));
        assertEquals(400,upload(a,new byte[]{1,2}).getStatusCodeValue());
        assertEquals(413,upload(a,new byte[2097153]).getStatusCodeValue());
        assertEquals(400,request(HttpMethod.DELETE,delete+"../test",a,null).getStatusCodeValue());
        String path = success(upload(a,png.toByteArray())).asText();
        Path root = Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),"imgs");
        Path file = root.resolve(path.substring(1));
        assertTrue(Files.isRegularFile(file));
        assertEquals(401,request(HttpMethod.DELETE,delete+path,null,null).getStatusCodeValue());
        assertEquals(403,request(HttpMethod.DELETE,delete+path,b,null).getStatusCodeValue());
        assertFalse(request(HttpMethod.GET,delete+path,a,null).getStatusCode().is2xxSuccessful());
        ObjectNode note = json.createObjectNode().put("shopId",1).put("title","T07 image").put("content","test").put("images","/imgs"+path);
        assertEquals(403,request(HttpMethod.POST,"/blog",b,note).getStatusCodeValue());
        assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_blog WHERE title='T07 image'",Integer.class).intValue());
        long id = success(request(HttpMethod.POST,"/blog",a,note)).asLong();
        assertEquals(id,database.queryForObject("SELECT blog_id FROM tb_blog_upload WHERE path=?",Long.class,path).longValue());
        assertEquals(403,request(HttpMethod.DELETE,delete+path,a,null).getStatusCodeValue());
        assertTrue(Files.exists(file));
        String draft = success(upload(a,png.toByteArray())).asText();
        success(request(HttpMethod.DELETE,delete+draft,a,null));
        assertFalse(Files.exists(root.resolve(draft.substring(1))));
        Files.write(root.resolve(draft.substring(1)),png.toByteArray());
        assertEquals(403,request(HttpMethod.DELETE,delete+draft,a,null).getStatusCodeValue());
        assertTrue(Files.exists(root.resolve(draft.substring(1))));
        String race = success(upload(a,png.toByteArray())).asText();
        note.put("images","/imgs"+race);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<JsonNode>> post = pool.submit(() -> request(HttpMethod.POST,"/blog",a,note));
            Future<ResponseEntity<JsonNode>> remove = pool.submit(() -> request(HttpMethod.DELETE,delete+race,a,null));
            boolean published = post.get().getStatusCodeValue()==200;
            assertEquals(published ? 403 : 200,remove.get().getStatusCodeValue());
            success(published ? post.get() : remove.get());
            assertEquals(403,(published ? remove.get() : post.get()).getStatusCodeValue());
            assertEquals(published,Files.exists(root.resolve(race.substring(1))));
            assertEquals(published ? 1 : 0,database.queryForObject("SELECT COUNT(*) FROM tb_blog_upload WHERE path=? AND blog_id IS NOT NULL",Integer.class,race).intValue());
        } finally { pool.shutdownNow(); }
        String missing = success(upload(a,png.toByteArray())).asText();
        Files.delete(root.resolve(missing.substring(1)));
        assertEquals(500,request(HttpMethod.DELETE,delete+missing,a,null).getStatusCodeValue());
    }

    private void loginAndSession() throws InterruptedException {
        assertEquals(401, request(HttpMethod.GET, "/user/me", null, null).getStatusCodeValue());
        expectFailure(request(HttpMethod.POST, "/user/code?phone=invalid", null, null), "手机号格式错误");
        String phone = phone(1);
        String code = sendCode(phone);
        expectFailure(request(HttpMethod.POST, "/user/login", null, loginBody(phone, "wrong")), "验证码错误");
        redis.expire(LOGIN_CODE_KEY + phone, 80, TimeUnit.MILLISECONDS);
        await(() -> !Boolean.TRUE.equals(redis.hasKey(LOGIN_CODE_KEY + phone)), 3);
        expectFailure(request(HttpMethod.POST, "/user/login", null, loginBody(phone, code)), "验证码错误");

        merchant = login(181);
        secondMerchant = login(182);
        database.update("INSERT INTO tb_shop_merchant VALUES (?,1),(?,2)",merchant.id,secondMerchant.id);
        Account first = login(1);
        Account second = login(2);
        assertNotEquals(first.id, second.id);
        assertFalse(first.token.equals(second.token), "Sessions must have distinct tokens");
        String tokenKey = LOGIN_USER_KEY + first.token;
        redis.expire(tokenKey, 25, TimeUnit.SECONDS);
        assertEquals(first.id, get("/user/me", first).path("id").asLong());
        assertTrue(redis.getExpire(tokenKey, TimeUnit.SECONDS) > 25, "Request should refresh token TTL");
        assertEquals(second.id, get("/user/me", second).path("id").asLong());
        redis.expire(tokenKey, 80, TimeUnit.MILLISECONDS);
        await(() -> !Boolean.TRUE.equals(redis.hasKey(tokenKey)), 3);
        assertEquals(401, request(HttpMethod.GET, "/user/me", first, null).getStatusCodeValue());
        assertEquals(second.id, get("/user/me", second).path("id").asLong());
    }

    private void signIn() {
        Account account = login(3);
        LocalDate today = LocalDate.now();
        assertEquals(0, get("/user/sign/count", account).asInt());
        success(request(HttpMethod.POST, "/user/sign", account, null));
        success(request(HttpMethod.POST, "/user/sign", account, null));
        assertEquals(1, get("/user/sign/count", account).asInt());
        String key = USER_SIGN_KEY + account.id + today.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        int previousDays = Math.min(today.getDayOfMonth() - 1, 2);
        for (int day = 1; day <= previousDays; day++) {
            redis.opsForValue().setBit(key, today.getDayOfMonth() - 1 - day, true);
        }
        assertEquals(1 + previousDays, get("/user/sign/count", account).asInt());
        if (previousDays>0) redis.opsForValue().setBit(key,today.getDayOfMonth()-2,false);
        assertEquals(1,get("/user/sign/count", account).asInt());
        assertEquals(0,get("/user/sign/count",login(423)).asInt());
        LocalDateTime first=today.plusMonths(1).withDayOfMonth(1).atStartOfDay();
        redis.opsForValue().setBit(key,today.lengthOfMonth()-1,true);
        redis.opsForValue().setBit(USER_SIGN_KEY+account.id+first.format(DateTimeFormatter.ofPattern(":yyyyMM")),0,true);
        com.hmdp.dto.Result streak=ReflectionTestUtils.invokeMethod(
                (Object) org.springframework.test.util.AopTestUtils.getUltimateTargetObject(
                        context.getBean(com.hmdp.service.IUserService.class)),"countAt",account.id,first);
        assertEquals(1,streak.getData());
    }

    private void shopCache() {
        assertEquals(10, get("/shop-type/list", null).size());
        assertTrue(ids(get("/shop/of/name?name=103&current=1", null)).contains(1L));
        String original = get("/shop/1", null).path("name").asText();
        String key = CACHE_SHOP_KEY + 1;
        assertTrue(redis.getExpire(key, TimeUnit.SECONDS) > 0);
        database.update("UPDATE tb_shop SET name = ? WHERE id = ?", "Regression database value", 1);
        try {
            assertEquals(original, get("/shop/1", null).path("name").asText(), "The cached result should win");
            success(request(HttpMethod.PUT, "/shop", merchant, json.createObjectNode().put("id", 1).put("name", "Regression updated shop")));
            assertEquals("Regression updated shop", database.queryForObject("SELECT name FROM tb_shop WHERE id = 1", String.class));
            assertEquals("Regression updated shop", get("/shop/1", null).path("name").asText());
        } finally {
            database.update("UPDATE tb_shop SET name = ? WHERE id = ?", original, 1);
            redis.delete(key);
        }
        long missingShop = 999999L;
        expectFailure(request(HttpMethod.GET, "/shop/" + missingShop, null, null), "店铺不存在");
        assertEquals("", redis.opsForValue().get(CACHE_SHOP_KEY + missingShop));
        assertTrue(redis.getExpire(CACHE_SHOP_KEY + missingShop, TimeUnit.SECONDS) > 0);
        expectFailure(request(HttpMethod.GET, "/shop/" + missingShop, null, null), "店铺不存在");
    }

    private void nearbyShops() {
        assertFalse(Boolean.TRUE.equals(redis.hasKey(SHOP_GEO_KEY + 1)), "Seed data contains no Redis GEO index");
        JsonNode seeded = get(SHOP_CATEGORY + "&x=120.149993&y=30.334229", null);
        assertTrue(seeded.isArray() && !seeded.isEmpty(), "Browser coordinates should return seed shops on cold start");
        assertTrue(Boolean.TRUE.equals(redis.hasKey(SHOP_GEO_KEY + 1)));

        int count = 8;
        int category = 90001;
        long firstId = 90001;
        for (int index = 0; index < count; index++) {
            long id = firstId + index;
            double longitude = 120.16 + (index - 3) * .001;
            double latitude = 30.27 + (index - 3) * .0008;
            database.update("INSERT INTO tb_shop (id,name,type_id,images,address,x,y,sold,comments,score) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    id, "Regression GEO " + id, category, "", "Fixture address", longitude, latitude, 0, 0, 50);
        }

        String categoryQuery = "/shop/of/type?typeId=" + category;
        String location = "&x=120.1601&y=30.2701";
        JsonNode first = get(categoryQuery + "&current=1" + location, null);
        JsonNode second = get(categoryQuery + "&current=2" + location, null);
        assertTrue(first.isArray() && second.isArray());
        assertFalse(first.isEmpty());
        assertFalse(second.isEmpty());
        List<Long> received = ids(first);
        received.addAll(ids(second));
        List<Long> expected = LongStream.range(firstId, firstId + count).boxed().collect(Collectors.toList());
        assertEquals(expected, received.stream().sorted().collect(Collectors.toList()), "GEO pages should return every fixture once");
        List<Double> distances = StreamSupport.stream(first.spliterator(), false)
                .map(item -> item.path("distance").asDouble(Double.NaN)).collect(Collectors.toList());
        second.forEach(item -> distances.add(item.path("distance").asDouble(Double.NaN)));
        assertTrue(distances.stream().allMatch(distance -> Double.isFinite(distance) && distance >= 0));
        assertEquals(distances.stream().sorted().collect(Collectors.toList()), distances, "Nearby shops should be ordered by distance across pages");
        JsonNode distant = get(categoryQuery + "&x=121.5&y=31.2", null);
        assertTrue(distant.isArray() && distant.isEmpty(), "An indexed category can have no shops near the requested coordinates");
    }

    private void rateLimit() throws InterruptedException {
        // The preceding GEO case shares this window. Wait on Redis rather than the host clock.
        await(() -> !redis.hasKey("rate_limit:v2:shop:127.0.0.1"), 12);
        for (int request = 0; request < 5; request++) {
            assertTrue(get(SHOP_CATEGORY, null).isArray());
        }
        ResponseEntity<JsonNode> rejected = request(HttpMethod.GET, SHOP_CATEGORY, null, null);
        assertEquals(429, rejected.getStatusCodeValue());
        assertTrue(rejected.getBody().path("errorMsg").asText().contains("查询次数过多"));
        assertNotNull(rejected.getHeaders().getFirst("Retry-After"));
        await(() -> !redis.hasKey("rate_limit:v2:shop:127.0.0.1"), 12);
        assertTrue(get(SHOP_CATEGORY, null).isArray());
    }

    private void limit13() throws Exception {
        org.springframework.data.redis.core.script.DefaultRedisScript<List> script =
                new org.springframework.data.redis.core.script.DefaultRedisScript<>();
        script.setLocation(new org.springframework.core.io.ClassPathResource("limiter.lua"));
        script.setResultType(List.class);
        String key = "rate_limit:test13:one";
        org.springframework.data.redis.core.script.DefaultRedisScript<Long> old = new org.springframework.data.redis.core.script.DefaultRedisScript<>(
                "local now=10000; math.randomseed(now); local random=math.random(1000000); redis.call('ZADD',KEYS[1],now,now..'-'..random); return redis.call('ZCARD',KEYS[1])", Long.class);
        redis.delete(key);
        for (int i=0;i<6;i++) assertEquals(1L,redis.execute(old,Collections.singletonList(key)));
        redis.delete(key);
        for (int i=0; i<6; i++) {
            List result = redis.execute(script, Collections.singletonList(key), "member-"+i, "10000", "5000", "5");
            assertEquals(i<5 ? 0L : 1L, result.get(0));
        }
        assertEquals(5L, redis.opsForZSet().size(key));
        long ttl = redis.getExpire(key,TimeUnit.MILLISECONDS);
        assertEquals(1L,redis.execute(script, Collections.singletonList(key), "rejected", "10001", "5000","5").get(0));
        assertTrue(redis.getExpire(key,TimeUnit.MILLISECONDS)<=ttl);
        assertEquals(1L, redis.execute(script, Collections.singletonList(key), "boundary-before", "14999", "5000","5").get(0));
        assertEquals(0L, redis.execute(script, Collections.singletonList(key), "boundary-at", "15000", "5000","5").get(0));
        assertEquals(1L, redis.opsForZSet().size(key));
        String second = "rate_limit:test13:two";
        redis.delete(second);
        List<String> keys = Arrays.asList(key, second);
        assertEquals(1L, redis.execute(script, keys, "atomic", "15000", "5000","1","5000","5").get(0));
        assertEquals(0L, redis.opsForZSet().size(second));
        redis.delete(keys);
        ExecutorService workers = Executors.newFixedThreadPool(10);
        try {
            List<Callable<Long>> calls = new ArrayList<>();
            for(int i=0;i<16;i++) {
                final int index=i;
                calls.add(() -> ((Number)redis.execute(script, Collections.singletonList(key), "parallel-"+index,"20000","5000","5").get(0)).longValue());
            }
            int allowed=0;
            for(Future<Long> future:workers.invokeAll(calls, 15, TimeUnit.SECONDS)) if(future.get()==0L) allowed++;
            assertEquals(5,allowed);
            assertEquals(5L,redis.opsForZSet().size(key));
        } finally { workers.shutdownNow(); redis.delete(key); }
        System.out.println("T13 legacy fixed member size=1/6; fixed millisecond 5/6, TTL, boundary and atomic dual-quota verified");
    }

    private void sources13() throws Exception {
        com.hmdp.observation.SeckillObservation observed = new com.hmdp.observation.SeckillObservation();
        com.hmdp.limiter.aop.RateLimiterAspect limiter = new com.hmdp.limiter.aop.RateLimiterAspect(
                redis, observed, 5, 5000, 1, 2000, 5, 5000, 2000, 1000);
        com.hmdp.limiter.annotation.RateLimiter rule = com.hmdp.controller.UserController.class
                .getMethod("sendCode", String.class, javax.servlet.http.HttpSession.class)
                .getAnnotation(com.hmdp.limiter.annotation.RateLimiter.class);
        org.springframework.mock.web.MockHttpServletRequest request = new org.springframework.mock.web.MockHttpServletRequest();
        request.setRemoteAddr("192.0.2.10");
        request.addHeader("X-Forwarded-For", "198.51.100.7");
        org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(
                new org.springframework.web.context.request.ServletRequestAttributes(request));
        try {
            limiter.check(null, rule);
            String samePhone=phone(957);
            com.hmdp.service.IUserService users=context.getBean(com.hmdp.service.IUserService.class);
            assertTrue(users.sendCode(samePhone,null).getSuccess());
            String originalCode=redis.opsForValue().get(LOGIN_CODE_KEY+samePhone);
            assertThrows(com.hmdp.limiter.exception.RateLimitException.class, () -> limiter.check(null,rule));
            request.setRemoteAddr("192.0.2.11");
            limiter.check(null,rule);
            org.springframework.web.server.ResponseStatusException cooldown = assertThrows(
                    org.springframework.web.server.ResponseStatusException.class, () -> users.sendCode(samePhone,null));
            assertEquals(429,cooldown.getStatus().value());
            assertEquals(originalCode,redis.opsForValue().get(LOGIN_CODE_KEY+samePhone));
            request.setRemoteAddr("192.0.2.10");
            await(() -> !Boolean.TRUE.equals(redis.hasKey("rate_limit:v2:code:192.0.2.10")), 3);
            limiter.check(null,rule);
            StringRedisTemplate missing = org.mockito.Mockito.mock(StringRedisTemplate.class);
            com.hmdp.limiter.aop.RateLimiterAspect noResult = new com.hmdp.limiter.aop.RateLimiterAspect(
                    missing, observed, 5,5000,1,500,5,5000,2000,1000);
            org.springframework.web.server.ResponseStatusException exception =
                    assertThrows(org.springframework.web.server.ResponseStatusException.class, () -> noResult.check(null,rule));
            assertEquals(503,exception.getStatus().value());
        } finally {
            org.springframework.web.context.request.RequestContextHolder.resetRequestAttributes();
        }
        assertEquals(3L, observed.snapshot().get("code.allow"));
        assertEquals(1L, observed.snapshot().get("code.limited"));
        assertEquals(1L, observed.snapshot().get("code.unavailable"));
        assertThrows(IllegalArgumentException.class, () -> new com.hmdp.limiter.aop.RateLimiterAspect(redis,observed,0,5000,1,2000,5,5000,2000,1000));
    }

    private ResponseEntity<JsonNode> second13(HttpMethod method, String path, Account account, String forwarded) {
        HttpHeaders headers = new HttpHeaders();
        if (account != null) headers.set("authorization", account.token);
        if (forwarded != null) headers.set("X-Forwarded-For", forwarded);
        return http.exchange("http://127.0.0.1:18082" + path, method, new HttpEntity<>(headers), JsonNode.class);
    }

    private void http13() throws Exception {
        Account a = login(170), b = login(171);
        long voucher = addVoucher("T13 quota");
        long other = addVoucher("T13 other quota");
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),
                "limit13").redirectErrorStream(true).redirectOutput(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),
                "limit13.log").toFile()).start();
        try {
            await(() -> {
                try { return second13(HttpMethod.GET, "/shop-type/list", null, null).getStatusCodeValue()==200; }
                catch (RuntimeException unavailable) { return false; }
            }, 60);
            String path = "/voucher-order/seckill/" + voucher;
            redis.delete("rate_limit:v2:shop:127.0.0.1");
            for(int i=0;i<5;i++) {
                ResponseEntity<JsonNode> response=i%2==0 ? request(HttpMethod.GET,SHOP_CATEGORY,null,null) : second13(HttpMethod.GET,SHOP_CATEGORY,null,"198.51.100.1");
                assertTrue(success(response).isArray());
            }
            assertEquals(429,second13(HttpMethod.GET,SHOP_CATEGORY,null,"198.51.100.2").getStatusCodeValue());
            redis.delete("rate_limit:v2:shop:127.0.0.1");
            redis.opsForValue().set("rate_limit:v2:shop:127.0.0.1","wrong-type");
            assertEquals(503,second13(HttpMethod.GET,SHOP_CATEGORY,null,null).getStatusCodeValue());
            redis.delete("rate_limit:v2:shop:127.0.0.1");
            assertEquals(401, second13(HttpMethod.POST, path, null, null).getStatusCodeValue());
            long order = success(second13(HttpMethod.POST,path,a,null)).asLong();
            for(int i=0;i<4;i++) assertEquals(order,success(second13(HttpMethod.POST,path,a,null)).asLong());
            assertEquals(429,second13(HttpMethod.POST,path,a,null).getStatusCodeValue());
            long second = success(second13(HttpMethod.POST,path,b,null)).asLong();
            assertNotEquals(order,second);
            assertEquals(second,success(second13(HttpMethod.POST,path,b,null)).asLong());
            assertEquals(second,success(second13(HttpMethod.POST,path,b,null)).asLong());
            assertEquals(429,second13(HttpMethod.POST,path,b,null).getStatusCodeValue());
            long otherOrder = success(second13(HttpMethod.POST,"/voucher-order/seckill/"+other,a,null)).asLong();
            await(() -> num("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",voucher)==2,20);
            assertEquals("3",redis.opsForValue().get(SECKILL_STOCK_KEY+voucher));
            assertEquals(3,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",voucher));
            await(() -> num("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",other)==1,20);
            for(long accepted : Arrays.asList(order,second,otherOrder)) {
                assertEquals(1,num("SELECT COUNT(*) FROM tb_seckill_order_result WHERE order_id=? AND result='CREATED'",accepted));
                assertEquals(1,num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=?",accepted));
            }
            await(() -> activity.inspect(voucher).get("stockGap").equals(0L) && activity.inspect(other).get("stockGap").equals(0L)
                    && Long.valueOf(1).equals(redis.opsForZSet().size("seckill:pending:"+voucher))
                    && Long.valueOf(1).equals(redis.opsForZSet().size("seckill:pending:"+other)), 10);
            String quotaStock=context.getBean(SeckillRecovery.class).command(""+voucher);
            String otherStock=context.getBean(SeckillRecovery.class).command(""+other);
            assertEquals("voucher="+voucher+" mysql=3 redis=3 orders=2 gap=0",quotaStock);
            assertEquals("voucher="+other+" mysql=4 redis=4 orders=1 gap=0",otherStock);
            ObjectNode evidence=json.createObjectNode();
            evidence.putArray("acceptedOrders").add(Long.toString(order)).add(Long.toString(second)).add(Long.toString(otherOrder));
            evidence.put("createdOrders",3);
            evidence.put("quotaStock",quotaStock);
            evidence.put("otherStock",otherStock);
            Files.write(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),"t13-order-evidence.json"),
                    json.writerWithDefaultPrettyPrinter().writeValueAsBytes(evidence));
            redis.delete("rate_limit:v2:code:127.0.0.1");
            for(int i=0;i<3;i++) {
                String phone = phone(950+i);
                success(second13(HttpMethod.POST,"/user/code?phone="+phone,null,"198.51.100."+i));
            }
            String denied = phone(953);
            assertEquals(429,second13(HttpMethod.POST,"/user/code?phone="+denied,null,"203.0.113.9").getStatusCodeValue());
            assertFalse(Boolean.TRUE.equals(redis.hasKey(LOGIN_CODE_KEY+denied)));
            String originalCode=redis.opsForValue().get(LOGIN_CODE_KEY+phone(950));
            redis.delete("rate_limit:v2:code:127.0.0.1");
            assertEquals(429,second13(HttpMethod.POST,"/user/code?phone="+phone(950),null,"192.0.2.8").getStatusCodeValue());
            assertEquals(originalCode,redis.opsForValue().get(LOGIN_CODE_KEY+phone(950)));
            com.hmdp.observation.SeckillObservation observed = context.getBean(com.hmdp.observation.SeckillObservation.class);
            assertTrue(observed.snapshot().getOrDefault("consume.created",0L)>=2);
            observed.report();
            Path log = Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),"limit13.log");
            await(() -> {
                try {
                    List<String> lines = Files.readAllLines(log, java.nio.charset.StandardCharsets.UTF_8);
                    return lines.stream().anyMatch(line -> line.contains("T13_COUNTS") && line.contains("code.target_limited=1")
                            && line.contains("seckill.limited=2"));
                } catch (java.io.IOException unavailable) { return false; }
            }, 10);
            try (java.util.stream.Stream<String> lines = Files.lines(log, java.nio.charset.StandardCharsets.UTF_8)) {
                assertTrue(lines.filter(line -> line.contains("T13_")).noneMatch(line ->
                        line.contains(a.token) || line.contains(b.token) || line.contains(phone(950))
                        || java.util.regex.Pattern.compile("\b"+originalCode+"\b").matcher(line).find()),
                        "T13 logs contain sensitive test data");
            }
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
    }

    private void blogs() {
        assertFalse(get("/blog/hot?current=1", null).isEmpty());
        Account author = login(4);
        Account reader = login(5);
        long id = publish(author, "Regression text blog");
        JsonNode detail = get("/blog/" + id, reader);
        assertEquals("Regression text blog", detail.path("title").asText());
        assertEquals(author.id, detail.path("userId").asLong());
        int initialLikes = detail.path("liked").asInt();
        success(request(HttpMethod.PUT, "/blog/like/" + id, reader, null));
        assertEquals(initialLikes + 1, get("/blog/" + id, reader).path("liked").asInt());
        assertTrue(ids(get("/blog/likes/" + id, reader)).contains(reader.id));
        success(request(HttpMethod.PUT, "/blog/like/" + id, reader, null));
        assertEquals(initialLikes, get("/blog/" + id, reader).path("liked").asInt());
        assertFalse(ids(get("/blog/likes/" + id, reader)).contains(reader.id));
    }

    private void follows() {
        Account first = login(6);
        Account second = login(7);
        Account target = login(8);
        follow(first, target, true);
        follow(second, target, true);
        assertTrue(get("/follow/or/not/" + target.id, first).asBoolean());
        assertTrue(ids(get("/follow/common/" + second.id, first)).contains(target.id));
        follow(first, target, false);
        assertFalse(get("/follow/or/not/" + target.id, first).asBoolean());
        assertFalse(ids(get("/follow/common/" + second.id, first)).contains(target.id));
    }

    private void race11(java.util.function.IntConsumer action) throws Exception {
        ExecutorService pool=Executors.newFixedThreadPool(20);
        java.util.concurrent.CyclicBarrier gate=new java.util.concurrent.CyclicBarrier(20);
        List<Future<?>> jobs=new ArrayList<>();
        try {
            for(int i=0;i<20;i++){
                int index=i;
                jobs.add(pool.submit(()->{gate.await(10,java.util.concurrent.TimeUnit.SECONDS);action.accept(index);return null;}));
            }
            for(Future<?> job:jobs) job.get(30,java.util.concurrent.TimeUnit.SECONDS);
        } finally {pool.shutdownNow();}
    }

    private void community() throws Exception {
        List<Account> users=new ArrayList<>();
        for(int i=400;i<420;i++) users.add(login(i));
        Account a=users.get(0), b=users.get(1);
        long id=publish(a,"T11 comments");
        String like="/blog/like/"+id;
        for(boolean target:new boolean[]{true,false}){
            race11(i->success(request(HttpMethod.PUT,like+"?liked="+target,b,null)));
            assertEquals(target?1:0,num("select liked from tb_blog where id=?",id));
            assertEquals(target?1:0,num("select count(*) from tb_blog_like where blog_id=?",id));
        }
        race11(i->success(request(HttpMethod.PUT,like,b,null)));
        assertEquals(0,num("select liked from tb_blog where id=?",id));
        race11(i->success(request(HttpMethod.PUT,like+"?liked=true",users.get(i),null)));
        assertEquals(20,num("select liked from tb_blog where id=?",id));
        assertEquals(20,num("select count(*) from tb_blog_like where blog_id=?",id));
        assertEquals(5,get("/blog/likes/"+id,a).size());
        race11(i->follow(b,a,true));
        assertEquals(1,num("select count(*) from tb_follow where user_id=? and follow_user_id=?",b.id,a.id));
        String path="/blog-comments";
        ObjectNode body=json.createObjectNode().put("blogId",id).put("userId",a.id);
        for(String bad:new String[]{"  ",String.join("",Collections.nCopies(256,"x"))})
            assertFalse(request(HttpMethod.POST,path,b,body.put("content",bad)).getBody().path("success").asBoolean());
        List<Long> expected=new ArrayList<>();
        for(int i=0;i<23;i++) expected.add(success(request(HttpMethod.POST,path,b,body.put("content","review "+i))).asLong());
        Collections.reverse(expected);
        String query=path+"?blogId="+id;
        List<Long> result=new ArrayList<>();
        for(int size:new int[]{10,10,3}){
            JsonNode page=get(query,a);
            assertEquals(size,page.path("list").size());
            result.addAll(ids(page.path("list")));
            query=path+"?blogId="+id+"&beforeId="+page.path("next").asLong();
        }
        assertEquals(expected,result);
        String remove=path+"/"+expected.get(0);
        assertFalse(request(HttpMethod.DELETE,remove,a,null).getBody().path("success").asBoolean());
        race11(i->success(request(HttpMethod.DELETE,remove,b,null)));
        assertEquals(22,num("select comments from tb_blog where id=?",id));
        assertEquals(22,num("select count(*) from tb_blog_comments where blog_id=? and status=0",id));
        JsonNode first=get(path+"?blogId="+id,a);
        success(request(HttpMethod.POST,path,b,body.put("content","newer")));
        success(request(HttpMethod.DELETE,path+"/"+expected.get(1),b,null));
        JsonNode next=get(path+"?blogId="+id+"&beforeId="+first.path("next").asLong(),a);
        assertEquals(expected.subList(11,21),ids(next.path("list")));
        assertEquals(401,request(HttpMethod.POST,path,null,body).getStatusCodeValue());
        follow(b,a,false);
        long later=publish(a,"after unfollow");
        assertNull(redis.opsForZSet().score(FEED_KEY+b.id,""+later));
    }

    private void rollback11() {
        Account author=login(421), reader=login(422);
        follow(reader,author,true);
        String key=FEED_KEY+reader.id;
        com.hmdp.dto.UserDTO current=new com.hmdp.dto.UserDTO();
        current.setId(author.id);
        com.hmdp.utils.UserHolder.saveUser(current);
        long existing=publish(author,"T11 rollback target");
        try {
            transaction.executeWithoutResult(tx->{
                com.hmdp.entity.Blog blog=new com.hmdp.entity.Blog();
                blog.setTitle("T11 rolled back");
                blog.setContent("test");
                blog.setShopId(1L);
                blog.setImages("");
                context.getBean(com.hmdp.service.IBlogService.class).saveBlog(blog);
                com.hmdp.controller.BlogCommentsController.Input input=new com.hmdp.controller.BlogCommentsController.Input();
                input.blogId=existing;
                input.content="rollback";
                context.getBean(com.hmdp.controller.BlogCommentsController.class).post(input);
                assertEquals(1,num("select comments from tb_blog where id=?",existing));
                tx.setRollbackOnly();
            });
        } finally { com.hmdp.utils.UserHolder.removeUser(); }
        assertEquals(0,num("select count(*) from tb_blog where title='T11 rolled back'"));
        assertEquals(0,num("select count(*) from tb_blog_comments where blog_id=?",existing));
        assertEquals(0,num("select comments from tb_blog where id=?",existing));
        assertEquals(1L,redis.opsForZSet().zCard(key).longValue());

        // Preserve the original inbox and force WRONGTYPE only for this synthetic reader.
        ch.qos.logback.classic.Logger logger=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(
                com.hmdp.service.impl.BlogServiceImpl.class);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> events=
                new ch.qos.logback.core.read.ListAppender<>();
        events.start();
        logger.addAppender(events);
        redis.rename(key,key+":backup");
        long id;
        try {
            redis.opsForValue().set(key,"wrong type");
            id=publish(author,"T11 missed delivery");
        } finally {
            redis.rename(key+":backup",key);
            logger.detachAppender(events);
            events.stop();
        }
        String prefix="Feed 待补投 blog="+id+" recipient="+reader.id+" score=";
        String record=events.list.stream().map(e->e.getFormattedMessage()).filter(m->m.startsWith(prefix)).findFirst().get();
        long score=Long.parseLong(record.substring(prefix.length()));
        assertNull(redis.opsForZSet().score(key,""+id));
        for(int n=0;n<2;n++) redis.opsForZSet().add(key,""+id,score);
        assertEquals(2L,redis.opsForZSet().zCard(key).longValue());
        assertEquals(score,redis.opsForZSet().score(key,""+id).longValue());
        assertTrue(ids(get("/blog/of/follow?lastId="+score+"&offset=0",reader).path("list")).contains(id));
    }

    private void migration11() throws Exception {
        String sql=new String(Files.readAllBytes(new ClassPathResource("db/t11-migrate.sql").getFile().toPath()),"UTF-8");
        Runnable migrate=()->transaction.executeWithoutResult(tx->{
            for(String statement:sql.split(";")) if(!statement.trim().isEmpty()) database.execute(statement);
        });
        database.execute("alter table tb_follow drop index uk_follow_pair");
        database.execute("alter table tb_blog_comments drop index idx_comment_page");
        database.update("update tb_blog set liked=liked+1 where id=6");
        try {assertThrows(org.springframework.dao.DataAccessException.class,migrate::run);}
        finally {database.update("update tb_blog set liked=liked-1 where id=6");}
        migrate.run();
        migrate.run();
        assertEquals(2,num("select count(*) from information_schema.statistics where table_schema=database() and table_name='tb_follow' and index_name='uk_follow_pair'"));
    }

    private void movement11() throws Exception {
        await(() -> !redis.hasKey("rate_limit:v2:shop:127.0.0.1"), 12);
        String path="/shop/of/type?typeId=9911&x=120&y=30";
        database.update("insert into tb_shop(id,name,type_id,images,address,x,y,sold,comments,score) values(99011,'Moved',9911,'','test',120,30,0,0,50)");
        assertEquals(1,get(path,null).size());
        assertEquals(120,get("/shop/99011",null).path("x").asInt());
        for(int x:new int[]{121,120}){
            database.update("update tb_shop set x=? where id=99011",x);
            redis.delete(Arrays.asList(SHOP_GEO_KEY+9911,"cache:shop:99011"));
            assertEquals(x==120?1:0,get(path,null).size());
            assertEquals(x,get("/shop/99011",null).path("x").asInt());
            assertEquals((double)x,redis.opsForGeo().position(SHOP_GEO_KEY+9911,"99011").get(0).getX(),0.0001);
        }
    }

    private void feed() {
        Account reader = login(9);
        Account author = login(10);
        follow(reader, author, true);
        String key = FEED_KEY + reader.id;
        long score = System.currentTimeMillis();
        List<Long> published = new ArrayList<>();
        for (int index = 0; index < 8; index++) {
            long id = publish(author, "Regression feed article " + index);
            assertNotNull(redis.opsForZSet().score(key, Long.toString(id)), "Publish should push to follower feed");
            redis.opsForZSet().add(key, Long.toString(id), index < 5 ? score : score - 1000);
            published.add(id);
        }
        long minTime = Long.MAX_VALUE;
        int offset = 0;
        List<Long> received = new ArrayList<>();
        for (int page = 0; page < 4; page++) {
            JsonNode response = get("/blog/of/follow?lastId=" + minTime + "&offset=" + offset, reader);
            List<Long> pageIds = ids(response.path("list"));
            assertEquals(2, pageIds.size());
            received.addAll(pageIds);
            minTime = response.path("minTime").asLong();
            offset = response.path("offset").asInt();
        }
        assertEquals(score - 1000, minTime);
        assertEquals(3, offset, "A new timestamp resets the offset before counting its subsequent pages");
        assertEquals(published, received.stream().sorted().collect(Collectors.toList()), "Each article must appear exactly once");
        JsonNode exhausted = get("/blog/of/follow?lastId=" + minTime + "&offset=" + offset, reader);
        assertTrue(exhausted.isMissingNode() || exhausted.isNull(), "The exhausted cursor must stay empty");
    }

    private void time09() throws Exception {
        Account a=login(272);
        long old=ordinary09(a);
        database.update("UPDATE tb_voucher_order SET pay_deadline=NULL WHERE id=?",old);
        for (String action:new String[]{"pay","cancel"})
            expectFailure(request(HttpMethod.POST,"/voucher-order/"+old+"/"+action,a,null),"历史");
        com.hmdp.service.impl.OrderLifecycle life=context.getBean(com.hmdp.service.impl.OrderLifecycle.class);
        long locked=ordinary09(a);
        ExecutorService pool=Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> pay=transaction.execute(status->{
                database.update("UPDATE tb_voucher_order SET pay_deadline=NOW()+INTERVAL 2 SECOND WHERE id=?",locked);
                Future<Boolean> pending=pool.submit(()->transaction.execute(tx->{
                    database.execute("SET SESSION innodb_lock_wait_timeout=10");
                    try { return life.act(locked,a.id,true).getSuccess(); }
                    finally { database.execute("SET SESSION innodb_lock_wait_timeout=2"); }
                }));
                try {
                    await(()->num("SELECT COUNT(*) FROM information_schema.processlist WHERE id<>CONNECTION_ID() "+
                            "AND info LIKE 'SELECT voucher_id,status,pay_value,pay_deadline%FOR UPDATE%'")>0,4);
                    assertEquals(1,num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND pay_deadline>NOW()",locked));
                    await(()->num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND pay_deadline<=NOW()",locked)==1,4);
                    assertFalse(pending.isDone());
                } catch(InterruptedException ex) {throw new IllegalStateException(ex);}
                return pending;
            });
            assertFalse(pay.get());
        } finally {pool.shutdownNow();}
        assertEquals(1,num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND status=4 AND close_reason='TIMEOUT'",locked));
        long id=ordinary09(a);
        transaction.executeWithoutResult(tx->{
            database.execute("SET timestamp=1800000000");
            try {
                database.update("UPDATE tb_voucher_order SET pay_deadline=NOW() WHERE id=?",id);
                assertFalse(life.act(id,a.id,true).getSuccess());
            } finally {database.execute("SET timestamp=0");}
        });
        assertEquals(4,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id));
        long onTime=ordinary09(a);
        life.notified("accepted",onTime,a.id,1990);
        life.notified("accepted",onTime,a.id,1990);
        assertEquals(2,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",onTime));
        assertTrue(change09(onTime,a,"pay"));
        assertEquals(1,num("SELECT COUNT(*) FROM tb_mock_payment WHERE order_id=?",onTime));
        long late=ordinary09(a);
        database.update("UPDATE tb_voucher_order SET pay_deadline=NOW()-INTERVAL 1 SECOND WHERE id=?",late);
        life.notified("late",late,a.id,1990);
        life.notified("late",late,a.id,1990);
        life.notified("bad",late,a.id,123);
        assertEquals(1,num("SELECT COUNT(*) FROM tb_mock_payment WHERE order_id=? AND state='REVIEW'",late));
        database.execute("ALTER TABLE tb_mock_payment ADD CONSTRAINT no_refund CHECK (state<>'REFUNDED')");
        try {
            jobs09().refunds();
            assertEquals(1,num("SELECT COUNT(*) FROM tb_mock_payment WHERE state='REFUND_PENDING' AND order_id=?",late));
        } finally {database.execute("ALTER TABLE tb_mock_payment DROP CHECK no_refund");}
        jobs09().refunds();
        life.notified("late",late,a.id,1990);
        assertEquals(1,num("SELECT COUNT(*) FROM tb_mock_payment WHERE state='REFUNDED' AND order_id=?",late));
        assertEquals(4,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",late));
    }

    private void returns09() throws Exception {
        Account a=login(273),b=login(274);
        long v=success(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("T09 returns").put("stock",1))).asLong();
        long ended=success(request(HttpMethod.POST,"/voucher/seckill",merchant,
                voucherBody("T09 end").put("endTime",LocalDateTime.now().plusSeconds(5).toString()))).asLong();
        assertTrue(activity.reserve(ended,a.id,880010).startsWith("NEW:"));
        long end=Long.parseLong(redis.opsForHash().get("seckill:activity:"+ended,"end").toString());
        await(()->redis.execute(new DefaultRedisScript<>("return tonumber(redis.call('time')[1])*1000",Long.class),
                java.util.Collections.emptyList())>=end,20);
        context.getBean(IVoucherOrderService.class).createVoucherOrder(order(ended,880010,a.id));
        assertTrue(get("/voucher-order/880010",a).path("actionable").asBoolean());
        database.update("UPDATE tb_voucher_order SET pay_deadline=NOW()-INTERVAL 1 SECOND WHERE id=880010");
        ExecutorService closing=Executors.newFixedThreadPool(2);
        try {
            Future<?> scan=closing.submit(()->jobs09().expire());
            assertFalse(change09(880010,a,"pay"));
            scan.get();
        } finally {closing.shutdownNow();}
        jobs09().sync();
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=880010 AND state='DONE'"));
        assertEquals("5",redis.opsForValue().get(SECKILL_STOCK_KEY+ended));
        assertEquals("ENDED",activity.reserve(ended,b.id,880011));
        long id=880001;
        assertTrue(activity.reserve(v,a.id,id).startsWith("NEW:"));
        assertFalse(change09(id,a,"pay"));
        assertFalse(change09(id,a,"cancel"));
        Thread.sleep(1100);
        context.getBean(IVoucherOrderService.class).createVoucherOrder(order(v,id,a.id));
        assertEquals(900,num("SELECT TIMESTAMPDIFF(SECOND,create_time,pay_deadline) FROM tb_voucher_order WHERE id=?",id));
        database.execute("ALTER TABLE tb_order_return ADD CONSTRAINT no_return CHECK(order_id<>880001)");
        try {
            assertFalse(change09(id,a,"cancel"));
            assertEquals(1,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id));
            assertEquals(0,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",v));
        } finally {database.execute("ALTER TABLE tb_order_return DROP CHECK no_return");}
        assertTrue(change09(id,a,"cancel"));
        assertEquals(1,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",v));
        assertNotNull(redis.opsForZSet().score("seckill:pending:"+v,""+id));
        Process worker=worker09("return09",""+id);
        try {
            await(()->Boolean.TRUE.equals(redis.opsForSet().isMember("seckill:returned:"+v,""+id)) || !worker.isAlive(),60);
            assertTrue(worker.isAlive());
        } finally {worker.destroyForcibly();assertTrue(worker.waitFor(10,TimeUnit.SECONDS));}
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=? AND state='PENDING'",id));
        assertTrue(context.getBean(SeckillRecovery.class).command(""+v).contains("RETURN_UNACK"));
        ExecutorService pool=Executors.newFixedThreadPool(10);
        try {
            List<Future<?>> list=new ArrayList<>();
            for(int i=0;i<20;i++) list.add(pool.submit(()->jobs09().restore(id)));
            for(Future<?> job:list) job.get();
        } finally {pool.shutdownNow();}
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=? AND state='DONE'",id));
        assertEquals("1",redis.opsForValue().get(SECKILL_STOCK_KEY+v));
        assertEquals("OLD:"+id,activity.reserve(v,a.id,880002));
        context.getBean(IVoucherOrderService.class).createVoucherOrder(order(v,id,a.id));
        long second=sale09(b,v);
        assertNotEquals(second,id);
        assertEquals(0,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",v));
        assertEquals("0",redis.opsForValue().get(SECKILL_STOCK_KEY+v));
        assertFalse(context.getBean(SeckillRecovery.class).command(""+v).contains("STOCK_MISMATCH"));
        assertTrue(change09(second,b,"cancel"));
        redis.delete(SECKILL_STOCK_KEY+v);
        jobs09().restore(second);
        assertFalse(redis.hasKey(SECKILL_STOCK_KEY+v));
        assertTrue(redis.hasKey("seckill:pause:"+v));
        assertEquals(1,num("SELECT attempts FROM tb_order_return WHERE order_id=?",second));
        for(int i=1;i<8;i++) jobs09().restore(second);
        assertTrue(jobs09().retryReviewed(second));
        assertFalse(jobs09().retryReviewed(second));
        redis.opsForValue().set(SECKILL_STOCK_KEY+v,"0");
        jobs09().restore(second);
        assertEquals("1",redis.opsForValue().get(SECKILL_STOCK_KEY+v));
    }

    private Process worker09(String mode,String id) throws Exception {
        return new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),
                mode,id).redirectErrorStream(true).redirectOutput(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),
                mode+".log").toFile()).start();
    }

    private void pages09() throws Exception {
        Account a=login(275);
        long id=ordinary09(a);
        long v=database.queryForObject("SELECT voucher_id FROM tb_voucher_order WHERE id=?",Long.class,id);
        database.execute("INSERT INTO tb_voucher_order(id,user_id,voucher_id,regular_request_id,pay_value,pay_deadline) "+
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<205) "+
                "SELECT 890000+n,"+a.id+","+v+",UUID(),1990,NOW()-INTERVAL 1 SECOND FROM seq");
        String count="SELECT COUNT(*) FROM tb_voucher_order WHERE id BETWEEN 890001 AND 890205 AND status=4";
        assertTrue(database.queryForList("EXPLAIN SELECT id,user_id FROM tb_voucher_order WHERE status=1 "+
                "AND pay_deadline<=NOW() ORDER BY pay_deadline,id LIMIT 100").toString().contains("idx_expiry"));
        database.execute("ALTER TABLE tb_voucher_order ADD CONSTRAINT stuck CHECK(id<>890002 OR status<>4)");
        try {
            jobs09().expire();
            assertEquals(204,num(count));
        } finally {database.execute("ALTER TABLE tb_voucher_order DROP CHECK stuck");}
        Process worker=worker09("scan09","0");
        try {
            await(()->num(count)==205 || !worker.isAlive(),60);
            assertEquals(205,num(count));
        } finally {worker.destroyForcibly();assertTrue(worker.waitFor(10,TimeUnit.SECONDS));}
        assertEquals(0,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id BETWEEN 890001 AND 890205"));
    }

    private void migration10() throws Exception {
        String sql=new String(Files.readAllBytes(new ClassPathResource("db/t10-migrate.sql").getFile().toPath()),"UTF-8")
                .replace("tb_order_redemption","trial10_code").replace("tb_order_refund","trial10_refund");
        Runnable migrate=()->transaction.executeWithoutResult(tx->{
            for(String part:sql.split(";")) if(!part.trim().isEmpty()) database.execute(part);
        });
        migrate.run();
        database.update("INSERT INTO trial10_refund VALUES(1,UUID(),'trial',99,'PENDING',0,NOW(),NULL)");
        migrate.run();
        assertEquals(1,num("SELECT COUNT(*) FROM trial10_refund WHERE amount=99"));
        assertEquals(2,num("SELECT COUNT(*) FROM trial09 WHERE id=status"));
        database.execute("ALTER TABLE trial10_code DROP INDEX uk_digest");
        assertThrows(org.springframework.dao.DataAccessException.class,migrate::run);
        database.execute("ALTER TABLE trial10_code ADD UNIQUE KEY uk_digest(digest)");
        database.execute("ALTER TABLE trial10_refund MODIFY amount INT");
        assertThrows(org.springframework.dao.DataAccessException.class,migrate::run);
    }

    private String code10(long id,Account a) {
        JsonNode result=success(request(HttpMethod.POST,"/voucher-order/"+id+"/code",a,null));
        assertEquals(300,result.path("expiresAt").asLong()-result.path("serverNow").asLong(),1);
        return result.get("code").asText();
    }

    private ResponseEntity<JsonNode> redeem10(Account a,int shop,String code) {
        return request(HttpMethod.POST,"/merchant/shops/"+shop+"/redeem",a,json.createObjectNode().put("code",code));
    }

    private long paid10(Account a) {
        long id=ordinary09(a);
        assertTrue(change09(id,a,"pay"));
        return id;
    }

    private void permissions10() throws Exception {
        Account a=login(281),b=login(282);
        long id=paid10(a);
        String path="/voucher-order/"+id;
        String code=code10(id,a);
        assertEquals(401,request(HttpMethod.GET,"/voucher-order/usable",null,null).getStatusCodeValue());
        assertEquals(401,request(HttpMethod.POST,path+"/refund",null,null).getStatusCodeValue());
        success(request(HttpMethod.POST,"/user/logout",b,null));
        assertEquals(401,redeem10(b,1,code).getStatusCodeValue());
        b=login(282);
        assertEquals(401,redeem10(null,1,code).getStatusCodeValue());
        assertEquals(403,redeem10(b,1,code).getStatusCodeValue());
        assertEquals(403,redeem10(secondMerchant,1,code).getStatusCodeValue());
        database.update("INSERT INTO tb_shop_merchant VALUES (?,2)",secondMerchant.id);
        try {expectFailure(redeem10(secondMerchant,2,code),"门店");}
        finally {database.update("DELETE FROM tb_shop_merchant WHERE user_id=?",secondMerchant.id);}
        assertEquals(403,redeem10(secondMerchant,2,code).getStatusCodeValue());
        assertEquals(0,get("/voucher-order/usable",b).get("items").size());
        assertFalse(change09(id,b,"code"));
        assertFalse(change09(id,b,"refund"));
        expectFailure(request(HttpMethod.POST,path+"/refund",a,json.createObjectNode().put("amount",1)),"参数");
        success(request(HttpMethod.POST,"/user/logout",b,null));
        assertEquals(401,request(HttpMethod.POST,path+"/code",b,null).getStatusCodeValue());
        expectFailure(redeem10(merchant,1,"forged"),"无效");
        database.update("UPDATE tb_order_redemption SET expires_at=NOW() WHERE order_id=?",id);
        expectFailure(redeem10(merchant,1,code),"过期");
        String fresh=code10(id,a);
        assertFalse(get(path,a).toString().contains(fresh));
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_redemption WHERE order_id=? AND LENGTH(digest)=32",id));
        expectFailure(redeem10(merchant,1,code),"无效");
        database.execute("ALTER TABLE tb_order_redemption ADD CONSTRAINT block10 CHECK(operator_id IS NULL)");
        try {
            assertFalse(redeem10(merchant,1,fresh).getBody().path("success").asBoolean());
            assertEquals(2,num("SELECT status+0 FROM tb_voucher_order WHERE id=? AND use_time IS NULL",id));
        } finally {database.execute("ALTER TABLE tb_order_redemption DROP CHECK block10");}
        success(redeem10(merchant,1,fresh));
        expectFailure(redeem10(merchant,1,fresh),"已核销");
        assertFalse(change09(id,a,"refund"));
        assertTrue(get(path,a).path("usedAt").asLong()>0);
        long old=paid10(a);
        database.update("UPDATE tb_voucher_order SET pay_deadline=NULL WHERE id=?",old);
        assertFalse(change09(old,a,"code"));
        assertFalse(change09(old,a,"refund"));
        long conflict=paid10(a);
        database.update("INSERT INTO tb_mock_payment(flow_id,order_id,amount,state) VALUES('extra10',?,1990,'PAID')",conflict);
        assertFalse(change09(conflict,a,"code"));
        assertFalse(change09(conflict,a,"refund"));
        long due=paid10(a);
        String expired=code10(due,a);
        database.update("UPDATE tb_voucher_order SET pay_time=NOW()-INTERVAL 30 DAY WHERE id=?",due);
        expectFailure(redeem10(merchant,1,expired),"过期");
        assertFalse(change09(due,a,"code"));
        assertTrue(change09(due,a,"refund"));
        due10(context.getBean(OrderRefunds.class),due);
        jobs09().processRefunds();
        long v=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T10 page"))).asLong();
        for(int n=0;n<21;n++) {
            ObjectNode body=json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString());
            String url="/voucher-order/regular/"+v;
            long order=success(request(HttpMethod.POST,url,a,body)).asLong();
            assertEquals(order,success(request(HttpMethod.POST,url,a,body)).asLong());
            assertTrue(change09(order,a,"pay"));
        }
        success(request(HttpMethod.PUT,"/merchant/vouchers/"+v+"/off-shelf",merchant,null));
        JsonNode page=get("/voucher-order/usable",a);
        assertEquals(20,page.get("items").size());
        JsonNode last=get("/voucher-order/usable?before="+page.get("next").asText(),a).get("items");
        assertEquals(1,last.size());
        assertEquals(21,num("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND status=2",v));
        assertEquals(0,num("SELECT COUNT(*) FROM tb_seckill_voucher WHERE voucher_id=?",v));
        assertFalse(redis.hasKey(SECKILL_STOCK_KEY+v));
        assertTrue(last.get(0).get("redeemable").asBoolean());
        code10(last.get(0).get("orderId").asLong(),a);
    }

    private void race10() throws Exception {
        Account a=login(283);
        ExecutorService pool=Executors.newFixedThreadPool(20);
        try {
            for(boolean flash:new boolean[]{false,true}) for(int mode=0;mode<3;mode++) {
                long v=flash?addVoucher("T10 race"):0;
                long id=flash?sale09(a,v):ordinary09(a);
                assertTrue(change09(id,a,"pay"));
                if(flash) {
                    database.update("UPDATE tb_seckill_voucher SET end_time=NOW() WHERE voucher_id=?",v);
                    activity.close(v);
                }
                String code=code10(id,a);
                java.util.concurrent.CountDownLatch gate=new java.util.concurrent.CountDownLatch(1);
                List<Future<Boolean>> tasks=new ArrayList<>();
                for(int k=0;k<20;k++) {
                    boolean use=mode==0 || mode==2 && k%2==0;
                    tasks.add(pool.submit(()->{
                        gate.await();
                        return use?redeem10(merchant,1,code).getBody().path("success").asBoolean():change09(id,a,"refund");
                    }));
                }
                gate.countDown();
                int wins=0;
                for(Future<Boolean> task:tasks) if(task.get()) wins++;
                int state=num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id);
                assertTrue(mode==0?state==3:mode==1?state==5:state==3 || state==5);
                assertEquals(state==3?1:mode==1?20:10,wins);
                if(state==5) {
                    expectFailure(redeem10(merchant,1,code),"退款");
                    await(()->num("SELECT COUNT(*) FROM tb_order_refund WHERE order_id=? AND next_try<=NOW()",id)==1,5);
                }
                jobs09().processRefunds();
                assertEquals(state==3?1:0,num("SELECT COUNT(*) FROM tb_order_redemption WHERE order_id=? AND operator_id=?",id,merchant.id));
                assertEquals(state==3?0:1,num("SELECT COUNT(*) FROM tb_order_refund WHERE order_id=? AND state='SUCCESS'",id));
                assertEquals(1,num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND status=? AND (use_time IS NOT NULL)=? AND (refund_time IS NOT NULL)=?",
                        id,state==3?3:6,state==3,state==5));
                assertEquals(0,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=?",id));
                if(flash) {
                    assertEquals(4,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",v));
                    assertEquals("4",redis.opsForValue().get(SECKILL_STOCK_KEY+v));
                    assertEquals(""+id,redis.opsForHash().get("seckill:buyers:"+v,""+a.id));
                }
            }
        } finally {pool.shutdownNow();}
    }

    private OrderRefunds.Receipt due10(OrderRefunds refunds,long id) throws InterruptedException {
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_refund WHERE order_id=? AND state='PENDING'",id));
        await(()->refunds.due().stream().anyMatch(r->r.getOrder()==id),5);
        return refunds.due().stream().filter(r->r.getOrder()==id).findFirst().orElseThrow(AssertionError::new);
    }

    private void recovery10() throws Exception {
        Account a=login(284);
        OrderRefunds refunds=context.getBean(OrderRefunds.class);
        long id=paid10(a);
        String path="/voucher-order/"+id+"/refund";
        database.execute("ALTER TABLE tb_order_refund ADD CONSTRAINT block10refund CHECK(order_id<>"+id+")");
        try {
            assertFalse(change09(id,a,"refund"));
            assertEquals(2,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id));
        } finally {database.execute("ALTER TABLE tb_order_refund DROP CHECK block10refund");}
        JsonNode result=success(request(HttpMethod.POST,path,a,null));
        OrderRefunds.Receipt receipt=due10(refunds,id);
        assertEquals(result.get("requestId").asText(),receipt.getRequest());
        database.execute("ALTER TABLE tb_order_refund ADD CONSTRAINT block10success CHECK(order_id<>"+id+" OR state<>'SUCCESS')");
        try {
            jobs09().processRefunds();
            assertEquals(5,num("SELECT status+0 FROM tb_voucher_order WHERE id=? AND refund_time IS NULL",id));
        } finally {database.execute("ALTER TABLE tb_order_refund DROP CHECK block10success");}
        assertEquals(1,num("SELECT attempts FROM tb_order_refund WHERE order_id=? AND state='PENDING'",id));
        for(int n=1;n<8;n++) {
            database.update("UPDATE tb_order_refund SET next_try=NOW()-INTERVAL 1 SECOND WHERE order_id=?",id);
            refunds.complete(receipt,false);
            assertEquals(1,num("SELECT COUNT(*) FROM tb_order_refund WHERE order_id=? AND attempts=? "+
                    "AND TIMESTAMPDIFF(SECOND,NOW(),next_try) BETWEEN ? AND ?",id,n+1,(1<<n)-1,(1<<n)+1));
        }
        assertEquals(8,num("SELECT attempts FROM tb_order_refund WHERE order_id=? AND state='REVIEW'",id));
        assertTrue(refunds.retryReviewed(id));
        assertFalse(refunds.retryReviewed(id));
        Process worker=worker09("scan09","0");
        try {
            await(()->num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id)==6 || !worker.isAlive(),60);
            assertEquals(6,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id));
        } finally {worker.destroyForcibly();assertTrue(worker.waitFor(10,TimeUnit.SECONDS));}
        String time="SELECT UNIX_TIMESTAMP(refund_time) FROM tb_voucher_order WHERE id=?";
        int at=num(time,id);
        refunds.complete(receipt,true);
        refunds.complete(receipt,false);
        assertEquals(at,num(time,id));
        assertEquals(receipt.getRequest(),success(request(HttpMethod.POST,path,a,null)).get("requestId").asText());
        assertEquals(1,num("SELECT attempts FROM tb_order_refund WHERE order_id=? AND state='SUCCESS'",id));
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_refund WHERE order_id=? AND amount=1990 AND flow_id=CONCAT('mock-',order_id)",id));
        long wrong=paid10(a);
        assertTrue(change09(wrong,a,"refund"));
        OrderRefunds.Receipt original=due10(refunds,wrong);
        refunds.complete(new OrderRefunds.Receipt(wrong,original.getRequest(),original.getFlow(),1),true);
        assertFalse(refunds.retryReviewed(wrong));
        assertEquals(5,num("SELECT status+0 FROM tb_voucher_order WHERE id=?",wrong));
        assertEquals("REVIEW",get("/voucher-order/"+wrong,a).get("refundState").asText());
    }

    private void wait10() throws Exception {
        Account a=login(285);
        long id=paid10(a);
        String code=code10(id,a);
        ExecutorService pool=Executors.newSingleThreadExecutor();
        try {
            Future<ResponseEntity<JsonNode>> result=transaction.execute(tx->{
                database.update("UPDATE tb_voucher_order SET pay_time=NOW()-INTERVAL 30 DAY+INTERVAL 1 SECOND WHERE id=?",id);
                Future<ResponseEntity<JsonNode>> pending=pool.submit(()->redeem10(merchant,1,code));
                try {
                    await(()->num("SELECT COUNT(*) FROM information_schema.processlist WHERE id<>CONNECTION_ID() "+
                            "AND info LIKE 'SELECT status FROM tb_voucher_order WHERE id=%FOR UPDATE%'")>0,2);
                    await(()->num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND pay_time+INTERVAL 30 DAY<=NOW()",id)==1,2);
                    assertFalse(pending.isDone());
                } catch(InterruptedException ex) {throw new IllegalStateException(ex);}
                return pending;
            });
            expectFailure(result.get(),"过期");
        } finally {pool.shutdownNow();}
    }

    private void migration09() throws Exception {
        String sql=new String(Files.readAllBytes(new ClassPathResource("db/t09-migrate.sql").getFile().toPath()),"UTF-8")
                .replace("tb_voucher_order","trial09").replace("tb_order_return","trial_returns")
                .replace("tb_mock_payment","trial_pay");
        database.execute("CREATE TABLE trial09 LIKE tb_voucher_order");
        database.execute("ALTER TABLE trial09 DROP INDEX idx_expiry,DROP pay_deadline,DROP close_time,DROP close_reason");
        database.execute("INSERT INTO trial09(id,user_id,voucher_id,status,pay_value,regular_request_id) VALUES "+
                "(1,1,1,1,99,UUID()),(2,2,2,2,NULL,NULL)");
        Runnable migrate=()->transaction.executeWithoutResult(tx->{
            for(String part:sql.split(";")) if(!part.trim().isEmpty()) database.execute(part);
        });
        migrate.run();
        migrate.run();
        assertEquals(2,num("SELECT COUNT(*) FROM trial09 WHERE pay_deadline IS NULL AND id=status "+
                "AND ((id=1 AND pay_value=99) OR (id=2 AND pay_value IS NULL))"));
        database.execute("ALTER TABLE trial09 MODIFY close_reason INT");
        assertThrows(org.springframework.dao.DataAccessException.class,migrate::run);
    }

    private int num(String sql,Object... args) {
        return database.queryForObject(sql,Integer.class,args);
    }

    private long ordinary09(Account a) {
        long voucher=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T09 regular"))).asLong();
        return success(request(HttpMethod.POST,"/voucher-order/regular/"+voucher,a,
                json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString()))).asLong();
    }

    private boolean change09(long id, Account a, String action) {
        return request(HttpMethod.POST,"/voucher-order/"+id+"/"+action,a,null).getBody().path("success").asBoolean();
    }

    private long sale09(Account a,long v) throws Exception {
        long id=success(reserve(v,a)).asLong();
        await(()->num("SELECT COUNT(*) FROM tb_voucher_order WHERE id=?",id)==1,15);
        return id;
    }

    private void race09() throws Exception {
        Account a=login(270), b=login(271);
        java.util.concurrent.ExecutorService pool=java.util.concurrent.Executors.newFixedThreadPool(20);
        try {
            for(boolean flash:new boolean[]{false,true}) for(int mode=0;mode<3;mode++) {
                long v=flash?addVoucher("T09 race"):0;
                long id=flash?sale09(a,v):ordinary09(a);
                String path="/voucher-order/"+id;
                assertEquals(900,num("SELECT TIMESTAMPDIFF(SECOND,create_time,pay_deadline) FROM tb_voucher_order WHERE id=?",id));
                int price=flash?100:1990;
                if(flash) {
                    database.update("UPDATE tb_voucher SET pay_value=101 WHERE id=?",v);
                    activity.close(v);
                }
                assertEquals(price,get(path,a).path("payValue").asInt());
                for(String action:new String[]{"pay","cancel"}) {
                    assertEquals(401,request(HttpMethod.POST,path+"/"+action,null,null).getStatusCodeValue());
                    expectFailure(request(HttpMethod.POST,path+"/"+action,b,null),"不可见");
                    expectFailure(request(HttpMethod.POST,path+"/"+action,a,json.createObjectNode().put("amount",1)),"参数");
                    expectFailure(request(HttpMethod.POST,path+"/"+action+"?userId=1",a,null),"参数");
                }
                List<Future<Boolean>> work=new java.util.ArrayList<>();
                java.util.concurrent.CountDownLatch gate=new java.util.concurrent.CountDownLatch(1);
                for(int i=0;i<20;i++) {
                    String action=(mode==0 || mode==2 && i%2==0)?"pay":"cancel";
                    work.add(pool.submit(()->{gate.await();return change09(id,a,action);}));
                }
                gate.countDown();
                int successes=0;
                for(Future<Boolean> result:work) if(result.get()) successes++;
                assertEquals(mode==2?10:20,successes);
                int status=num("SELECT status+0 FROM tb_voucher_order WHERE id=?",id);
                assertTrue(mode==0?status==2:mode==1?status==4:status==2 || status==4);
                assertEquals(status==2?1:0,num("SELECT COUNT(*) FROM tb_mock_payment WHERE order_id=? AND amount=? AND state='PAID'",id,price));
                assertEquals(flash && status==4?1:0,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=?",id));
                jobs09().sync();
                if(flash) {
                    int stock=status==2?4:5;
                    assertEquals(stock,num("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?",v));
                    assertEquals(""+stock,redis.opsForValue().get(SECKILL_STOCK_KEY+v));
                    assertFalse(reserve(v,b).getBody().path("success").asBoolean());
                }
            }
        } finally { pool.shutdownNow(); }
    }

    private com.hmdp.service.impl.OrderJobs jobs09() {
        return context.getBean(com.hmdp.service.impl.OrderJobs.class);
    }

    private void migration08() throws Exception {
        String sql=new String(Files.readAllBytes(new ClassPathResource("db/t08-migrate.sql").getFile().toPath()),"UTF-8")
                .replace("tb_voucher_order","t08_trial");
        database.execute("CREATE TABLE t08_trial AS SELECT id,user_id,voucher_id,status FROM tb_voucher_order WHERE 1=0");
        database.execute("INSERT INTO t08_trial VALUES (1,1,1,2),(2,1,1,1)");
        Runnable migrate=()->transaction.executeWithoutResult(status->{
            for (String part:sql.split(";")) if (!part.trim().isEmpty()) database.execute(part);
        });
        migrate.run();
        migrate.run();
        assertEquals(2,database.queryForObject("SELECT COUNT(*) FROM t08_trial WHERE pay_value IS NULL AND regular_request_id IS NULL AND status=3-id",Integer.class).intValue());
        database.execute("ALTER TABLE t08_trial MODIFY pay_value INT");
        assertThrows(org.springframework.dao.DataAccessException.class,migrate::run);
    }

    private void cache08() {
        com.hmdp.config.VoucherCacheProperties config=context.getBean(com.hmdp.config.VoucherCacheProperties.class);
        String mode=config.getMode();
        try {
            for(String name:java.util.Arrays.asList("mysql","redis","caffeine")){
                config.setMode(name);
                String path="/voucher/list/1";
                get(path,null);
                long id=addVoucher("T08 "+name);
                assertTrue(ids(get(path,null)).contains(id));
                List<String> keys=SeckillActivity.keys(id);
                redis.opsForHash().put(keys.get(0),"state","STAGED");
                assertEquals("待开放",get("/merchant/shops/1/vouchers",merchant).get(0).path("saleStatus").asText());
                activity.initialize(id);
                if ("redis".equals(name)) redis.delete(keys.get(1));
                else redis.opsForValue().set(keys.get(5),"1");
                assertEquals("待核对",get("/merchant/shops/1/vouchers",merchant).get(0).path("saleStatus").asText());
                success(request(HttpMethod.PUT,"/merchant/vouchers/"+id+"/off-shelf",merchant,null));
                assertFalse(ids(get(path,null)).contains(id));
            }
        } finally {config.setMode(mode);}
    }

    private void cache12Rebuild() throws Exception {
        com.hmdp.utils.CacheClient cache=context.getBean(com.hmdp.utils.CacheClient.class);
        for (String prefix : Arrays.asList(CACHE_SHOP_KEY, CACHE_VOUCHER_LIST_KEY)) {
            String key=prefix+999990;
            cache.invalidate(key);
            java.util.concurrent.atomic.AtomicInteger reads=new java.util.concurrent.atomic.AtomicInteger();
            ExecutorService pool=Executors.newFixedThreadPool(32);
            java.util.concurrent.CountDownLatch start=new java.util.concurrent.CountDownLatch(1);
            try {
                List<Future<String>> calls=new ArrayList<>();
                for(int i=0;i<32;i++) calls.add(pool.submit(()->{
                    start.await();
                    return cache.load(key,()->{
                        reads.incrementAndGet();
                        return database.queryForObject("SELECT name FROM tb_shop WHERE id=1",String.class);
                    },60000,1000);
                }));
                start.countDown();
                String value=calls.get(0).get(10,TimeUnit.SECONDS);
                for(Future<String> call:calls) assertEquals(value,call.get(10,TimeUnit.SECONDS));
                assertEquals(1,reads.get());
                System.out.println("T12 "+prefix+" 32 requests SQL reads="+reads.get());
                cache.invalidate(key);
                java.util.concurrent.CountDownLatch loaded=new java.util.concurrent.CountDownLatch(1);
                java.util.concurrent.CountDownLatch resume=new java.util.concurrent.CountDownLatch(1);
                Future<String> old=pool.submit(()->cache.load(key,()->{
                    loaded.countDown();
                    try { resume.await(); } catch(InterruptedException e) {throw new IllegalStateException(e);}
                    return "old";
                },60000,1000));
                assertTrue(loaded.await(3,TimeUnit.SECONDS));
                cache.invalidate(key);
                assertEquals("new",cache.load(key,()->"new",60000,1000));
                resume.countDown();
                assertEquals("new",old.get(5,TimeUnit.SECONDS));
                assertEquals("new",redis.opsForValue().get(key));
                cache.invalidate(key);
                String lock=com.hmdp.utils.CacheClient.lockKey(key);
                assertThrows(IllegalStateException.class,()->cache.load(key,()->{
                    throw new IllegalStateException("source failed");
                },60000,1000));
                assertFalse(redis.hasKey(lock));
                redis.opsForValue().set(lock,"another-owner",10,TimeUnit.SECONDS);
                assertThrows(org.springframework.web.server.ResponseStatusException.class,
                        ()->cache.load(key,()->{throw new AssertionError("unexpected DB read");},60000,1000));
                assertEquals("another-owner",redis.opsForValue().get(lock));
                cache.invalidate(key);
                java.util.concurrent.CountDownLatch leaseRead=new java.util.concurrent.CountDownLatch(1);
                java.util.concurrent.CountDownLatch leaseResume=new java.util.concurrent.CountDownLatch(1);
                Future<String> expired=pool.submit(()->cache.load(key,()->{
                    leaseRead.countDown();
                    try {leaseResume.await();} catch(InterruptedException e){throw new IllegalStateException(e);}
                    return "expired";
                },60000,1000));
                assertTrue(leaseRead.await(3,TimeUnit.SECONDS));
                redis.expire(lock,1,TimeUnit.MILLISECONDS);
                await(()->!redis.hasKey(lock),2);
                assertTrue(Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock,"new-owner",10,TimeUnit.SECONDS)));
                redis.opsForValue().set(key,"fresh");
                leaseResume.countDown();
                assertEquals("fresh",expired.get(5,TimeUnit.SECONDS));
                assertEquals("new-owner",redis.opsForValue().get(lock));
                assertEquals("fresh",redis.opsForValue().get(key));
                cache.invalidate(key);
            } finally {pool.shutdownNow();}
        }
        com.hmdp.service.cache.CacheInvalidation invalidation=context.getBean(com.hmdp.service.cache.CacheInvalidation.class);
        String key=CACHE_SHOP_KEY+999990;
        redis.opsForValue().set(key,"old");
        transaction.executeWithoutResult(tx->{
            invalidation.record(CACHE_SHOP_KEY,999990);
            tx.setRollbackOnly();
        });
        assertEquals("old",redis.opsForValue().get(key));
        assertEquals(0,num("SELECT COUNT(*) FROM tb_cache_invalidation WHERE shop_id=999990"));
        redis.delete(key);
    }

    private void cache12Retries() throws Exception {
        com.hmdp.service.cache.CacheInvalidation invalidation=context.getBean(com.hmdp.service.cache.CacheInvalidation.class);
        com.hmdp.utils.CacheClient real=context.getBean(com.hmdp.utils.CacheClient.class);
        String key=CACHE_SHOP_KEY+1, otherKey=CACHE_SHOP_KEY+2;
        String original=get("/shop/1",null).path("name").asText();
        get("/shop/2",null);
        String cached=redis.opsForValue().get(key), otherCached=redis.opsForValue().get(otherKey);
        database.execute("ALTER TABLE tb_cache_invalidation ADD CONSTRAINT t12_rollback CHECK (shop_id<>1)");
        try {
            assertFalse(request(HttpMethod.PUT,"/shop",merchant,json.createObjectNode().put("id",1)
                    .put("name","T12 rollback")).getBody().path("success").asBoolean());
            assertEquals(original,database.queryForObject("SELECT name FROM tb_shop WHERE id=1",String.class));
            assertEquals(cached,redis.opsForValue().get(key));
        } finally {database.execute("ALTER TABLE tb_cache_invalidation DROP CHECK t12_rollback");}

        long vanished=999991;
        database.update("INSERT INTO tb_shop(id,name,type_id,images,address,x,y,sold,comments,score) "+
                "VALUES (?,?,1,'','fixture',120,30,0,0,50)",vanished,"T12 zero row");
        database.update("INSERT INTO tb_shop_merchant VALUES (?,?)",merchant.id,vanished);
        String vanishedKey=CACHE_SHOP_KEY+vanished;
        get("/shop/"+vanished,null);
        String beforeDelete=redis.opsForValue().get(vanishedKey);
        ExecutorService pool=Executors.newSingleThreadExecutor();
        try {
            Future<ResponseEntity<JsonNode>> changed=transaction.execute(tx->{
                database.queryForObject("SELECT id FROM tb_shop WHERE id=? FOR UPDATE",Long.class,vanished);
                Future<ResponseEntity<JsonNode>> pending=pool.submit(()->request(HttpMethod.PUT,"/shop",merchant,
                        json.createObjectNode().put("id",vanished).put("name","T12 zero rows update")));
                try {
                    await(()->num("SELECT COUNT(*) FROM information_schema.processlist WHERE id<>CONNECTION_ID() "+
                            "AND info LIKE 'UPDATE tb_shop%T12 zero rows update%'")>0,2);
                } catch(InterruptedException e) {throw new IllegalStateException(e);}
                database.update("DELETE FROM tb_shop WHERE id=?",vanished);
                return pending;
            });
            expectFailure(changed.get(5,TimeUnit.SECONDS),"更新失败");
            assertEquals(beforeDelete,redis.opsForValue().get(vanishedKey));
            assertEquals(0,num("SELECT COUNT(*) FROM tb_cache_invalidation WHERE shop_id=?",vanished));
        } finally {
            pool.shutdownNow();
            database.update("DELETE FROM tb_shop_merchant WHERE shop_id=?",vanished);
            database.update("DELETE FROM tb_shop WHERE id=?",vanished);
            real.invalidate(vanishedKey);
        }

        com.hmdp.utils.CacheClient broken=new com.hmdp.utils.CacheClient(redis) {
            @Override public void invalidate(String target) {
                if(key.equals(target)) throw new IllegalStateException("injected repeated failure");
                real.invalidate(target);
            }
        };
        ReflectionTestUtils.setField(invalidation,"cache",broken);
        try {
            for(String name:Arrays.asList("T12 retry first","T12 retry second"))
                success(request(HttpMethod.PUT,"/shop",merchant,json.createObjectNode().put("id",1).put("name",name)));
            assertEquals("T12 retry second",database.queryForObject("SELECT name FROM tb_shop WHERE id=1",String.class));
            assertEquals(cached,redis.opsForValue().get(key));
            await(()->num("SELECT COUNT(*) FROM tb_cache_invalidation WHERE cache_prefix=? AND shop_id=1 AND attempts>=3",
                    CACHE_SHOP_KEY)==2,10);
            List<Map<String,Object>> tasks=database.queryForList("SELECT attempts,TIMESTAMPDIFF(MICROSECOND,NOW(3),next_attempt)/1000 AS remainingMs "+
                    "FROM tb_cache_invalidation WHERE cache_prefix=? AND shop_id=1",CACHE_SHOP_KEY);
            assertEquals(2,tasks.size());
            for(Map<String,Object> task:tasks) {
                assertTrue(((Number)task.get("attempts")).intValue()>=3);
                assertTrue(((Number)task.get("remainingMs")).longValue()>0);
            }
            System.out.println("T12 consecutive failure tasks="+tasks);
        } finally {ReflectionTestUtils.setField(invalidation,"cache",real);}
        await(()->num("SELECT COUNT(*) FROM tb_cache_invalidation WHERE cache_prefix=? AND shop_id=1",CACHE_SHOP_KEY)==0,8);
        assertEquals("T12 retry second",get("/shop/1",null).path("name").asText());
        assertEquals(otherCached,redis.opsForValue().get(otherKey));
        success(request(HttpMethod.PUT,"/shop",merchant,json.createObjectNode().put("id",1).put("name",original)));
        com.hmdp.config.VoucherCacheProperties config=context.getBean(com.hmdp.config.VoucherCacheProperties.class);
        String mode=config.getMode();
        try {
            config.setMode("redis");
            get("/voucher/list/1",null);
            get("/voucher/list/2",null);
            String unaffected=redis.opsForValue().get(CACHE_VOUCHER_LIST_KEY+2);
            assertNotNull(unaffected);
            long id=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T12 isolated voucher"))).asLong();
            assertTrue(ids(get("/voucher/list/1",null)).contains(id));
            assertEquals(unaffected,redis.opsForValue().get(CACHE_VOUCHER_LIST_KEY+2));
            success(request(HttpMethod.PUT,"/merchant/vouchers/"+id+"/off-shelf",merchant,null));
            assertFalse(ids(get("/voucher/list/1",null)).contains(id));
            assertEquals(unaffected,redis.opsForValue().get(CACHE_VOUCHER_LIST_KEY+2));
            long sale=addVoucher("T12 activity retry");
            assertTrue(ids(get("/voucher/list/1",null)).contains(sale));
            assertTrue(redis.hasKey(CACHE_VOUCHER_LIST_KEY+1));
            redis.opsForHash().put(SeckillActivity.keys(sale).get(0),"state","STAGED");
            activity.initialize(sale);
            assertFalse(redis.hasKey(CACHE_VOUCHER_LIST_KEY+1));
            assertTrue(ids(get("/voucher/list/1",null)).contains(sale));
            success(request(HttpMethod.PUT,"/merchant/vouchers/"+sale+"/off-shelf",merchant,null));
            assertFalse(redis.hasKey(CACHE_VOUCHER_LIST_KEY+1));
            assertFalse(ids(get("/voucher/list/1",null)).contains(sale));
            assertEquals(unaffected,redis.opsForValue().get(CACHE_VOUCHER_LIST_KEY+2));
        } finally {config.setMode(mode);}
    }

    private void cache12Instances() throws Exception {
        Process child=worker09("cache12","unused");
        com.hmdp.config.VoucherCacheProperties config=context.getBean(com.hmdp.config.VoucherCacheProperties.class);
        String mode=config.getMode();
        try {
            TestRestTemplate other=client(1500);
            String url="http://127.0.0.1:18082/voucher/list/1";
            await(()->{
                try { return other.getForObject(url,JsonNode.class).path("success").asBoolean(); }
                catch(RuntimeException e) {return false;}
            },45);
            config.setMode("caffeine");
            // A and B execute the same normal HTTP endpoints against a cold L2 key.
            CacheSqlCounter.enabled=true;
            for(String kind:Arrays.asList("shop","voucher")) {
                String counter="test:t12:"+kind+"-sql";
                String path="shop".equals(kind)?"/shop/1":"/voucher/list/999990";
                String key="shop".equals(kind)?CACHE_SHOP_KEY+1:CACHE_VOUCHER_LIST_KEY+999990;
                context.getBean(com.hmdp.utils.CacheClient.class).invalidate(key);
                redis.opsForValue().set(counter,"0");
                ExecutorService pool=Executors.newFixedThreadPool(32);
                java.util.concurrent.CountDownLatch start=new java.util.concurrent.CountDownLatch(1);
                try {
                    List<Future<JsonNode>> responses=new ArrayList<>();
                    for(int i=0;i<32;i++){
                        String base=i%2==0?BASE_URL:"http://127.0.0.1:18082";
                        responses.add(pool.submit(()->{start.await();return other.getForObject(base+path,JsonNode.class);}));
                    }
                    start.countDown();
                    JsonNode expected=responses.get(0).get(10,TimeUnit.SECONDS);
                    assertTrue(expected.path("success").asBoolean());
                    for(Future<JsonNode> response:responses) assertEquals(expected,response.get(10,TimeUnit.SECONDS));
                    assertEquals("1",redis.opsForValue().get(counter));
                    System.out.println("T12 dual JVM "+kind+" 32 HTTP requests mapper SQL=1");
                } finally {pool.shutdownNow();redis.delete(counter);}
            }
            for(int round=0;round<3;round++){
                get("/voucher/list/1",null);
                other.getForObject(url,JsonNode.class);
                long start=System.nanoTime();
                long id=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T12 "+round))).asLong();
                assertTrue(ids(get("/voucher/list/1",null)).contains(id));
                long lastOld=-1, firstNew=-1;
                while(TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start)<6500){
                    long elapsed=TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start);
                    boolean present=ids(other.getForObject(url,JsonNode.class).path("data")).contains(id);
                    if(present && firstNew<0) firstNew=elapsed;
                    if(!present) {assertEquals(-1,firstNew);lastOld=elapsed;}
                    Thread.sleep(100);
                }
                System.out.println("T12 round="+round+" lastOldMs="+lastOld+" firstNewMs="+firstNew);
                assertTrue(firstNew>=0 && firstNew<=6000);
            }
            // Commit with an injected deletion failure in B, then terminate it before its next retry.
            String original=get("/shop/1",null).path("name").asText();
            String key=CACHE_SHOP_KEY+1;
            long failureStart=System.nanoTime();
            Files.createFile(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),"cache12-fault"));
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
            assertEquals(0,child.exitValue());
            await(()->num("SELECT COUNT(*) FROM tb_cache_invalidation WHERE shop_id=1 AND cache_prefix=?",CACHE_SHOP_KEY)==0
                    && !redis.hasKey(key),5);
            System.out.println("T12 writer crash and retry ms="+TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-failureStart));
            assertEquals("T12 committed after failure",get("/shop/1",null).path("name").asText());
            Path run=Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"));
            Files.move(run.resolve("cache12.log"),run.resolve("cache12-crash.log"));
            Files.delete(run.resolve("cache12-fault"));
            child=worker09("cache12","restart");
            await(()->{
                try {
                    return "T12 committed after failure".equals(other.getForObject(
                            "http://127.0.0.1:18082/shop/1",JsonNode.class).path("data").path("name").asText());
                } catch(RuntimeException e) {return false;}
            },45);
            success(request(HttpMethod.PUT,"/shop",merchant,json.createObjectNode().put("id",1).put("name",original)));
        } finally {
            CacheSqlCounter.enabled=false;
            config.setMode(mode);
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
    }

    private void race08() throws Exception {
        Account buyer=login(174);
        long id=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T08 rollback"))).asLong();
        String path="/voucher-order/regular/"+id;
        ObjectNode key=json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString());
        database.execute("ALTER TABLE tb_voucher_order ADD CONSTRAINT t08_fail_order CHECK (user_id<>"+buyer.id+")");
        try {
            assertFalse(request(HttpMethod.POST,path,buyer,key).getBody().path("success").asBoolean());
        } finally { database.execute("ALTER TABLE tb_voucher_order DROP CHECK t08_fail_order"); }
        assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",Integer.class,id).intValue());
        success(request(HttpMethod.POST,path,buyer,key));
        ExecutorService pool=Executors.newFixedThreadPool(2);
        try {
            for(int i=0;i<5;i++){
                long v=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T08 race"))).asLong();
                ObjectNode intent=json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString());
                Future<Boolean> buy=pool.submit(()->request(HttpMethod.POST,"/voucher-order/regular/"+v,buyer,intent)
                        .getBody().path("success").asBoolean());
                Future<JsonNode> close=pool.submit(()->success(request(HttpMethod.PUT,"/merchant/vouchers/"+v+"/off-shelf",merchant,null)));
                close.get();
                assertEquals(buy.get()?1:0,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",Integer.class,v).intValue());
                assertEquals(2,database.queryForObject("SELECT status FROM tb_voucher WHERE id=?",Integer.class,v).intValue());
            }
        } finally {pool.shutdownNow();}
        long sale=addVoucher("T08 close retry");
        String close="/merchant/vouchers/"+sale+"/off-shelf";
        database.execute("ALTER TABLE tb_voucher ADD CONSTRAINT t08_fail_close CHECK (title<>'T08 close retry' OR status<>2)");
        try {
            assertFalse(request(HttpMethod.PUT,close,merchant,null).getBody().path("success").asBoolean());
            assertEquals("closed",redis.opsForValue().get(SeckillActivity.keys(sale).get(5)));
            assertFalse(reserve(sale,buyer).getBody().path("success").asBoolean());
        } finally {database.execute("ALTER TABLE tb_voucher DROP CHECK t08_fail_close");}
        success(request(HttpMethod.PUT,close,merchant,null));
    }

    private void orders08() throws Exception {
        Account a=login(172), b=login(173);
        String list="/merchant/shops/1/vouchers";
        assertEquals(403,request(HttpMethod.GET,list,secondMerchant,null).getStatusCodeValue());
        database.update("INSERT INTO tb_shop_merchant VALUES (?,2)",merchant.id);
        assertEquals(2,get("/merchant/shops",merchant).size());
        database.update("DELETE FROM tb_shop_merchant WHERE user_id=? AND shop_id=2",merchant.id);
        for (ObjectNode bad : java.util.Arrays.asList(normal(1," "),normal(1,"x").put("stock",2),
                normal(1,"x").put("payValue",3001),normal(1,"x").put("payValue",1.5),
                voucherBody("expired").put("endTime",LocalDateTime.now().minusMinutes(1).toString()),
                voucherBody("bad stock").put("stock",0))) {
            assertFalse(request(HttpMethod.POST,bad.path("type").asInt()==0?"/voucher":"/voucher/seckill",merchant,bad)
                    .getBody().path("success").asBoolean());
        }
        long sale=addVoucher("T08 sale");
        long id=success(request(HttpMethod.POST,"/voucher",merchant,normal(1,"T08 normal"))).asLong();
        String off="/merchant/vouchers/"+id+"/off-shelf", path="/voucher-order/regular/"+id;
        assertEquals(401,request(HttpMethod.PUT,off,null,null).getStatusCodeValue());
        assertEquals(403,request(HttpMethod.PUT,off,secondMerchant,null).getStatusCodeValue());
        assertEquals(id,get(list,merchant).get(0).path("id").asLong());
        int sent=sends.size();
        ObjectNode key=json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString());
        assertFalse(request(HttpMethod.POST,"/voucher-order/regular/"+sale,a,key).getBody().path("success").asBoolean());
        assertFalse(reserve(id,a).getBody().path("success").asBoolean());
        java.util.concurrent.ExecutorService pool=java.util.concurrent.Executors.newFixedThreadPool(20);
        Set<String> results=new java.util.HashSet<>();
        try {
            List<java.util.concurrent.Future<String>> tasks=new java.util.ArrayList<>();
            for(int i=0;i<20;i++) tasks.add(pool.submit(()->success(request(HttpMethod.POST,path,a,key)).asText()));
            for(java.util.concurrent.Future<String> task:tasks) results.add(task.get());
        } finally { pool.shutdownNow(); }
        assertEquals(1,results.size());
        String order=results.iterator().next();
        assertEquals(1,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?",Integer.class,id).intValue());
        assertFalse(request(HttpMethod.POST,"/voucher-order/regular/1",a,key).getBody().path("success").asBoolean());
        assertNotEquals(order,success(request(HttpMethod.POST,path,b,key)).asText());
        assertFalse(request(HttpMethod.GET,"/voucher-order/"+order,b,null).getBody().path("success").asBoolean());
        database.update("UPDATE tb_voucher SET pay_value=2000 WHERE id=?",id);
        assertEquals(1990,get("/voucher-order/"+order,a).path("payValue").asInt());
        for(int i=0;i<21;i++) results.add(success(request(HttpMethod.POST,path,a,
                json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString()))).asText());
        assertEquals(22,results.size());
        assertEquals(sent,sends.size());
        assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=?",Integer.class,id).intValue());
        assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher WHERE voucher_id=?",Integer.class,id).intValue());
        assertFalse(redis.hasKey(SECKILL_STOCK_KEY+id));
        assertFalse(redis.hasKey("seckill:buyers:"+id));
        assertEquals("5",redis.opsForValue().get(SECKILL_STOCK_KEY+sale));
        assertFalse(database.queryForList("EXPLAIN SELECT id FROM tb_voucher_order WHERE user_id=? AND id<? ORDER BY id DESC LIMIT 21",a.id,Long.MAX_VALUE).isEmpty());
        database.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,status) VALUES(?,?,?,2)",710000001L,b.id,id);
        JsonNode legacy=get("/voucher-order/710000001",b);
        assertEquals("PAID",legacy.path("status").asText());
        assertTrue(legacy.path("payValue").isMissingNode() || legacy.path("payValue").isNull());
        success(request(HttpMethod.PUT,off,merchant,null));
        success(request(HttpMethod.PUT,off,merchant,null));
        assertEquals(order,success(request(HttpMethod.POST,path,a,key)).asText());
        assertFalse(request(HttpMethod.POST,path,a,json.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString())).getBody().path("success").asBoolean());
        String accepted=success(reserve(sale,a)).asText();
        results.add(accepted);
        success(request(HttpMethod.PUT,"/merchant/vouchers/"+sale+"/off-shelf",merchant,null));
        assertFalse(reserve(sale,b).getBody().path("success").asBoolean());
        JsonNode page=get("/voucher-order/mine",a);
        assertEquals(20,page.path("items").size());
        for(JsonNode item:page.path("items")) assertTrue(results.remove(item.path("orderId").asText()));
        for(JsonNode item:get("/voucher-order/mine?before="+page.path("next").asText(),a).path("items"))
            assertTrue(results.remove(item.path("orderId").asText()));
        assertTrue(results.isEmpty());
        await(()->database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND voucher_id=? AND user_id=?",
                Integer.class,Long.valueOf(accepted),sale,a.id)==1,30);
    }

    private ObjectNode normal(long shop,String title) {
        return json.createObjectNode().put("shopId",shop).put("title",title).put("type",0)
                .put("payValue",1990).put("actualValue",3000);
    }

    private void regularVoucher() {
        assertEquals(Integer.valueOf(1), database.queryForObject("SELECT status FROM tb_voucher WHERE id = 1 AND shop_id = 1 AND type = 0", Integer.class));
        database.update("INSERT INTO tb_voucher (id,shop_id,title,pay_value,actual_value,type,status) VALUES "
                + "(90001,1,'Regression inactive voucher',100,200,0,2),(90002,1,'Regression expired voucher',100,200,1,3)");
        List<Long> visible = ids(get("/voucher/list/1", null));
        assertTrue(visible.contains(1L), "An active regular voucher should be visible to the shop page");
        assertFalse(visible.contains(90001L));
        assertFalse(visible.contains(90002L));
    }

    private void newVoucher() {
        long id = addVoucher("Regression new seckill voucher");
        assertTrue(ids(get("/voucher/list/1", null)).contains(id));
        assertEquals(Integer.valueOf(5), database.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, id));
        String redisStock = redis.opsForValue().get(SECKILL_STOCK_KEY + id);
        Account account = login(11);
        ResponseEntity<JsonNode> firstReservation = reserve(id, account);
        assertAll(
                () -> assertEquals("5", redisStock, "New voucher must initialize Redis stock"),
                () -> success(firstReservation)
        );
        redis.delete(SECKILL_STOCK_KEY + id);
        expectFailure(reserve(id, account), "秒杀库存暂不可用");
        assertFalse(Boolean.TRUE.equals(redis.hasKey(SECKILL_STOCK_KEY + id)), "Missing stock must never be refilled from MySQL");
        assertEquals(Long.valueOf(1), redis.opsForHash().size("seckill:buyers:" + id) - 1L);

        LocalDateTime now = LocalDateTime.now();
        Voucher rollback = new Voucher().setShopId(1L).setTitle("Regression rolled back voucher")
                .setType(1).setPayValue(100L).setActualValue(200L).setStock(5)
                .setBeginTime(now.minusHours(1)).setEndTime(now.plusHours(1));
        transaction.executeWithoutResult(status -> {
            publishAsMerchant(rollback);
            assertNull(redis.opsForValue().get(SECKILL_STOCK_KEY + rollback.getId()));
            status.setRollbackOnly();
        });
        assertNull(redis.opsForValue().get(SECKILL_STOCK_KEY + rollback.getId()));
        assertEquals(Integer.valueOf(0), database.queryForObject("SELECT COUNT(*) FROM tb_voucher WHERE id = ?", Integer.class, rollback.getId()));
        assertEquals(Integer.valueOf(0), database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, rollback.getId()));
    }

    private void seckill() throws Exception {
        long voucher = addVoucher("Regression concurrent reservations voucher");
        long duplicates = addVoucher("Regression duplicate reservation voucher");
        List<Callable<ResponseEntity<JsonNode>>> requests = new ArrayList<>();
        for (int user = 20; user < 40; user++) {
            Account account = login(user);
            requests.add(() -> reserve(voucher, account));
        }
        // Warm the Kafka producer with an unrelated voucher and check the duplicate branch while stock remains.
        Account sameUser = login(40);
        long original = success(reserve(duplicates, sameUser)).asLong();
        assertEquals(original, success(reserve(duplicates, sameUser)).asLong());
        assertEquals("4", redis.opsForValue().get(SECKILL_STOCK_KEY + duplicates));

        ExecutorService workers = Executors.newFixedThreadPool(20);
        List<Long> successfulReservations = new ArrayList<>();
        try {
            for (Future<ResponseEntity<JsonNode>> future : workers.invokeAll(requests, 20, TimeUnit.SECONDS)) {
                ResponseEntity<JsonNode> response = future.get();
                if (response.getBody() != null && response.getBody().path("success").asBoolean()) {
                    successfulReservations.add(success(response).asLong());
                } else {
                    expectFailure(response, EMPTY_STOCK);
                }
            }
        } finally {
            workers.shutdownNow();
        }
        assertEquals(5, successfulReservations.size());
        assertEquals(5, successfulReservations.stream().distinct().count());
        assertEquals("0", redis.opsForValue().get(SECKILL_STOCK_KEY + voucher));
        assertEquals(Long.valueOf(5), redis.opsForHash().size("seckill:buyers:" + voucher) - 1L);
    }

    private void seckillPersistence() throws Exception {
        long voucher = addVoucher("Regression seckill persistence");
        List<Account> accounts = new ArrayList<>();
        List<Callable<ResponseEntity<JsonNode>>> requests = new ArrayList<>();
        for (int user = 50; user < 70; user++) {
            Account account = login(user);
            accounts.add(account);
            requests.add(() -> reserve(voucher, account));
        }
        assertEquals(20, accounts.stream().map(a -> a.id).distinct().count());

        ExecutorService workers = Executors.newFixedThreadPool(20);
        List<Future<ResponseEntity<JsonNode>>> results;
        try {
            results = workers.invokeAll(requests, 20, TimeUnit.SECONDS);
        } finally {
            workers.shutdownNow();
        }
        Map<Long, Long> accepted = new LinkedHashMap<>();
        List<String> errors = new ArrayList<>();
        int soldOut = 0;
        // invokeAll returns futures in submission order, regardless of response timing.
        for (int i = 0; i < results.size(); i++) {
            Future<ResponseEntity<JsonNode>> result = results.get(i);
            if (result.isCancelled()) {
                errors.add("timeout");
                continue;
            }
            try {
                ResponseEntity<JsonNode> response = result.get();
                JsonNode body = response.getBody();
                if (response.getStatusCodeValue() != 200 || body == null) {
                    errors.add("HTTP " + response.getStatusCodeValue());
                } else if (body.path("success").asBoolean()) {
                    long id = success(response).asLong();
                    if (id <= 0 || accepted.put(id, accounts.get(i).id) != null) {
                        errors.add("invalid or duplicate order " + id);
                    }
                } else if (body.path("success").isBoolean() && EMPTY_STOCK.equals(body.path("errorMsg").asText())) {
                    soldOut++;
                } else {
                    errors.add("unexpected rejection");
                }
            } catch (ExecutionException failure) {
                errors.add(failure.getCause().getClass().getSimpleName());
            }
        }
        String stock = redis.opsForValue().get(SECKILL_STOCK_KEY + voucher);
        Set<String> members = redis.opsForHash().keys("seckill:buyers:" + voucher).stream()
                .map(Object::toString).filter(key -> !key.equals("_")).collect(Collectors.toSet());
        Set<String> users = accepted.values().stream().map(String::valueOf).collect(Collectors.toSet());
        System.out.printf("T01 voucher=%d orderToUser=%s soldOut=%d errors=%s redisStock=%s members=%s%n",
                voucher, accepted, soldOut, errors, stock, members);
        assertTrue(errors.isEmpty(), errors.toString());
        assertEquals(15, soldOut);
        assertEquals(5, accepted.size());
        assertEquals(5, users.size());
        assertEquals("0", stock);
        assertEquals(users, members);
        assertEquals(6L,redis.opsForHash().size("seckill:records:" + voucher).longValue());
        assertPersisted(voucher, accepted);
        new KafkaRegression(context).probe(voucher,accepted);
        await(() -> redis.opsForZSet().size("seckill:created:" + voucher) == 6L,5);
        assertEquals(1L,redis.opsForZSet().size("seckill:pending:" + voucher).longValue());
        accepted.forEach((order,user) -> {
            assertEquals(order.toString(), redis.opsForHash().get("seckill:buyers:" + voucher, user.toString()));
            long time = redis.opsForZSet().score("seckill:created:" + voucher, order.toString()).longValue();
            assertEquals(user + ":" + voucher + ":" + time, redis.opsForHash().get("seckill:records:" + voucher, order.toString()));
        });
        System.out.println("T01 Spring Kafka listener IDs=" +
                (listeners == null ? "registry unavailable" : listeners.getListenerContainerIds()));
    }

    private void assertPersisted(long voucher, Map<Long, Long> accepted) throws InterruptedException {
        NamedParameterJdbcTemplate jdbc = new NamedParameterJdbcTemplate(database);
        MapSqlParameterSource params = new MapSqlParameterSource("voucher", voucher)
                .addValue("ids", accepted.keySet());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            Set<Long> missing = new LinkedHashSet<>(accepted.keySet());
            List<Long> extra = new ArrayList<>();
            List<String> mismatches = new ArrayList<>();
            List<Long> orders = jdbc.query(
                    "SELECT id, user_id, voucher_id FROM tb_voucher_order WHERE voucher_id = :voucher OR id IN (:ids)",
                    params, (row, index) -> {
                        long id = row.getLong("id");
                        long user = row.getLong("user_id");
                        long actualVoucher = row.getLong("voucher_id");
                        if (!missing.remove(id)) {
                            extra.add(id);
                        } else if (user != accepted.get(id) || actualVoucher != voucher) {
                            mismatches.add(id + " user=" + user + " voucher=" + actualVoucher);
                        }
                        return id;
                    });
            Integer stock = database.queryForObject(
                    "SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, voucher);
            boolean matched = missing.isEmpty() && extra.isEmpty() && mismatches.isEmpty() && Integer.valueOf(0).equals(stock);
            if (matched || System.nanoTime() >= deadline) {
                System.out.printf("T01 mysqlOrders=%s mysqlStock=%s missing=%s extra=%s mismatches=%s%n",
                        orders, stock, missing, extra, mismatches);
                assertTrue(matched, "MySQL orders or stock did not match reservations within 10 seconds");
                return;
            }
            Thread.sleep(200);
        }
    }

    private void browserOrders() throws Exception {
        org.springframework.kafka.listener.MessageListenerContainer listener = listeners.getListenerContainer("seckill-v1");
        listener.stop();
        try {
            LocalDateTime now=LocalDateTime.now();
            success(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("T08 preview")
                    .put("beginTime",now.plusHours(1).toString()).put("endTime",now.plusHours(2).toString())));
            success(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("T08 ended")
                    .put("endTime",now.plusSeconds(3).toString())));
            long sold=success(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("T08 sold").put("stock",1))).asLong();
            success(reserve(sold,login(175)));
            long voucher = addVoucher("T06 Browser");
            Account owner = login(163), other = login(164), renewed = login(163);
            String counter = "icr:order:" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
            String count = redis.opsForValue().get(counter);
            if (count != null && Long.parseLong(count) % 2 != 0) redis.opsForValue().increment(counter);
            Path dir = Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"));
            Process browser = new ProcessBuilder("node","../regression/orders-browser.mjs")
                    .redirectErrorStream(true).redirectOutput(dir.resolve("browser.log").toFile()).start();
            try {
                try (java.io.OutputStream input = browser.getOutputStream()) {
                    input.write((owner.token+"\n"+other.token+"\n"+renewed.token+"\n"+merchant.token).getBytes("UTF-8"));
                }
                Path signal = dir.resolve("resume");
                await(() -> Files.exists(signal) || !browser.isAlive(), 100);
                assertTrue(Files.exists(signal), "Browser stopped before resume, see browser.log");
                String id = new String(Files.readAllBytes(signal),"UTF-8");
                assertEquals(id,redis.opsForHash().get("seckill:buyers:"+voucher,""+owner.id));
                assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id=?",Integer.class,id).intValue());
                listener.start();
                await(()->{
                    jobs09().processRefunds();
                    return !browser.isAlive();
                },100);
                assertEquals(0,browser.exitValue(),"See browser.log");
                assertEquals(id,database.queryForObject("SELECT id FROM tb_voucher_order WHERE user_id=? AND voucher_id=?",
                        String.class,owner.id,voucher));
                assertFalse(redis.opsForHash().hasKey("seckill:mine:"+owner.id,id));
                System.out.println("T06 browser, Redis and SQL matched order="+id);
            } finally {
                if (browser.isAlive()) browser.destroyForcibly();
            }
        } finally {
            if (!listener.isRunning()) listener.start();
        }
    }

    private void orderView() {
        Account owner = login(161), other = login(162);
        long v = addVoucher("T06 owner");
        long id = 9007199254740993L;
        String path = "/voucher-order/" + id;
        assertTrue(activity.reserve(v,owner.id,id).startsWith("NEW:"));
        assertEquals("OLD:"+id,activity.reserve(v,owner.id,id));
        JsonNode accepted = success(reserve(v,owner));
        assertTrue(accepted.isTextual(), "Accepted order ID must be a JSON string");
        assertEquals(""+id,accepted.textValue());
        ResponseEntity<JsonNode> detail = request(HttpMethod.GET,path,owner,null);
        assertEquals("no-store",detail.getHeaders().getCacheControl());
        assertEquals("PROCESSING",success(detail).path("status").asText());
        assertEquals(""+id,success(detail).path("orderId").textValue());
        assertEquals(""+v,success(detail).path("voucherId").textValue());
        assertEquals(401,request(HttpMethod.GET,"/voucher-order/mine",null,null).getStatusCodeValue());
        expectFailure(request(HttpMethod.GET,"/voucher-order/99999999",other,null),"不可见");
        assertEquals(401,request(HttpMethod.GET,path,null,null).getStatusCodeValue());
        expectFailure(request(HttpMethod.GET,path+"?userId="+owner.id,other,null),"不可见");
        assertEquals(0,get("/voucher-order/mine?userId="+owner.id,other).path("items").size());
        redis.opsForHash().put("seckill:delivery:"+v,id+":review","LIMIT");
        assertEquals("REVIEW",get(path,owner).path("status").asText());
        context.getBean(IVoucherOrderService.class).createVoucherOrder(order(v,id,owner.id));
        assertEquals("UNPAID",get(path,owner).path("status").asText());
        assertEquals(1,get("/voucher-order/mine",owner).path("items").size());
        expectFailure(request(HttpMethod.GET,path,other,null),"不可见");
    }

    private void orderPages() {
        Account a = login(165);
        long v = addVoucher("T06 pages");
        String key = "seckill:mine:"+a.id;
        redis.opsForValue().set(key,"invalid");
        assertEquals("UNAVAILABLE",activity.reserve(v,a.id,860000));
        assertEquals("5",redis.opsForValue().get("seckill:stock:"+v));
        redis.delete(key);
        v = addVoucher("T06 retry");
        assertTrue(activity.reserve(v,a.id,860001).startsWith("NEW:"));
        redis.opsForHash().put("seckill:delivery:"+v,"860001:review","LIMIT");
        assertEquals("RELEASED",context.getBean(SeckillRecovery.class).command(""+v,"terminate","860001","confirmed"));
        assertFalse(redis.hasKey(key));
        assertTrue(activity.reserve(v,a.id,860002).startsWith("NEW:"));
        assertEquals("FAILED",get("/voucher-order/860001",a).path("status").asText());
        assertEquals("PROCESSING",get("/voucher-order/860002",a).path("status").asText());
        for (int i=0;i<19;i++) database.update(
                "INSERT INTO tb_seckill_order_result(order_id,user_id,voucher_id,result,reason) VALUES(?,?,?,'TERMINATED','fixture')",
                859900+i,a.id,v);
        JsonNode page = get("/voucher-order/mine",login(165));
        assertEquals(20,page.path("items").size());
        assertEquals("860002",page.at("/items/0/orderId").textValue());
        assertEquals("859901",page.path("next").textValue());
        JsonNode last = get("/voucher-order/mine?before="+page.path("next").asText(),a);
        assertEquals(1,last.path("items").size());
        assertEquals("859900",last.at("/items/0/orderId").textValue());
    }

    private void redisRecovery() throws Exception {
        assertEquals(1, get("/shop/1", null).path("id").asInt());
        Account owner = login(165);
        long restored = addVoucher("T09 redis outage");
        assertTrue(activity.reserve(restored,owner.id,880099).startsWith("NEW:"));
        context.getBean(IVoucherOrderService.class).createVoucherOrder(order(restored,880099,owner.id));
        assertTrue(change09(880099,owner,"cancel"));
        long active=addVoucher("T08 close outage");
        verifyRecovery("redis", "/shop/1", 5000, 15, () -> {
            jobs09().sync();
            assertEquals(1,num("SELECT attempts FROM tb_order_return WHERE order_id=880099"));
            voucherCreationWhileRedisIsDown();
            assertThrows(org.springframework.dao.DataAccessException.class,()->activity.close(active));
            assertEquals(1,database.queryForObject("SELECT status FROM tb_voucher WHERE id=?",Integer.class,active).intValue());
            assertOutageResponse("orders-redis",5000,()->request(HttpMethod.GET,"/voucher-order/mine",owner,null));
            assertEquals(503,request(HttpMethod.GET,SHOP_CATEGORY,null,null).getStatusCodeValue());
            assertEquals(503,request(HttpMethod.POST,"/user/code?phone="+phone(954),null,null).getStatusCodeValue());
            assertEquals(503,reserve(active,owner).getStatusCodeValue());
        });
        jobs09().sync();
        assertEquals("5",redis.opsForValue().get(SECKILL_STOCK_KEY+restored));
        assertEquals(1,num("SELECT COUNT(*) FROM tb_order_return WHERE order_id=880099 AND state='DONE'"));
        activity.close(active);
        assertEquals("待初始化",get("/merchant/shops/1/vouchers",merchant).get(0).path("saleStatus").asText());
        activity.initialize(outageId);
        assertEquals("5", redis.opsForValue().get(SECKILL_STOCK_KEY + outageId));
    }

    private void voucherCreationWhileRedisIsDown() {
        String title = "Regression creation without Redis";
        Integer seckillRows = database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher", Integer.class);
        assertOutageResponse("logout-redis",5000,()->request(HttpMethod.POST,"/user/logout",merchant,null));
        assertOutageResponse("merchant-redis",5000,()->request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody(title)));
        assertEquals(seckillRows,database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher", Integer.class));
        // 模拟已认证后 Redis 才中断，保留 V1 提交后初始化恢复断言。
        LocalDateTime now = LocalDateTime.now();
        Voucher pending = new Voucher().setShopId(1L).setTitle(title).setType(1).setStock(5)
                .setPayValue(100L).setActualValue(200L).setBeginTime(now.minusHours(1)).setEndTime(now.plusHours(1));
        publishAsMerchant(pending);
        outageId = pending.getId();
        assertEquals("PENDING", database.queryForObject("SELECT init_state FROM tb_seckill_voucher WHERE voucher_id=?", String.class, outageId));
        assertEquals(seckillRows + 1, database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher", Integer.class).intValue());
    }

    private void publishAsMerchant(Voucher voucher) {
        com.hmdp.dto.UserDTO user = new com.hmdp.dto.UserDTO();
        user.setId(merchant.id);
        com.hmdp.utils.UserHolder.saveUser(user);
        try { vouchers.addSeckillVoucher(voucher); }
        finally { com.hmdp.utils.UserHolder.removeUser(); }
    }

    private void migrateActivity() {
        for (int i = 0; i < 2; i++) {
            database.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
                try (java.sql.Statement statement = connection.createStatement()) {
                    try {
                        org.springframework.jdbc.datasource.init.ScriptUtils.executeSqlScript(connection,
                                new ClassPathResource("db/t03-migrate.sql"));
                    } finally {
                        statement.execute("SET SESSION sql_mode=@t03_mode");
                    }
                }
                return null;
            });
        }
        assertEquals(0, database.queryForObject("SELECT COUNT(*) FROM tb_seckill_voucher WHERE init_state!='UNKNOWN'",Integer.class).intValue());
    }

    private void interruptActivity() throws Exception {
        for (int stock : new int[]{0,5}) {
            LocalDateTime now = LocalDateTime.now().withNano(0);
            Voucher invalid = new Voucher().setShopId(1L).setType(1).setStock(stock).setBeginTime(now)
                    .setEndTime(stock == 0 ? now.plusMinutes(1) : now.plusNanos(1));
            assertThrows(IllegalArgumentException.class, () -> publishAsMerchant(invalid));
            assertNull(invalid.getId());
        }
        Account user = login(43);
        for (String phase : new String[]{"PENDING","READY"}) {
            long id = addVoucher("T03 stage " + phase);
            List<String> keys = SeckillActivity.keys(id);
            // Recreate each interruption point on an unused isolated fixture.
            redis.opsForHash().put(keys.get(0),"state","STAGED");
            database.update("UPDATE tb_seckill_voucher SET init_state=? WHERE voucher_id=?",phase,id);
            expectFailure(reserve(id,user),"秒杀库存暂不可用");
            activity.initialize(id);
            success(reserve(id,user));
            activity.initialize(id);
            assertEquals("4",redis.opsForValue().get(keys.get(1)));
            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                Future<?> closing = pool.submit(() -> activity.close(id));
                Future<String> racing = pool.submit(() -> activity.reserve(id,999,888));
                closing.get();
                String result = racing.get();
                assertTrue(result.startsWith("NEW:") || "UNAVAILABLE".equals(result));
                assertEquals("UNAVAILABLE",activity.reserve(id,998,887));
                assertEquals(result.startsWith("NEW:") ? "3" : "4",redis.opsForValue().get(keys.get(1)));
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private void bounds() throws Exception {
        Account user = login(41);
        int before = sends.size();
        for (int offset : new int[]{-5, 5}) {
            LocalDateTime start = LocalDateTime.now().plusHours(offset);
            long id = success(request(HttpMethod.POST, "/voucher/seckill", merchant, voucherBody("T03 window")
                    .put("beginTime",start.toString()).put("endTime",(offset<0 ? LocalDateTime.now().plusSeconds(3) : start.plusHours(1)).toString()))).asLong();
            if (offset<0) {
                long end=Long.parseLong(redis.opsForHash().get("seckill:activity:"+id,"end").toString());
                await(()->redis.execute(new DefaultRedisScript<>("return tonumber(redis.call('time')[1])*1000",Long.class),
                        java.util.Collections.emptyList())>=end,15);
            }
            expectFailure(reserve(id,user), offset < 0 ? "活动已结束" : "活动未开始");
            assertEquals("5",redis.opsForValue().get(SECKILL_STOCK_KEY + id));
        }
        long id = addVoucher("T03 clock");
        List<String> keys = SeckillActivity.keys(id);
        long start = Long.parseLong(redis.opsForHash().get(keys.get(0),"start").toString());
        long end = Long.parseLong(redis.opsForHash().get(keys.get(0),"end").toString());
        String lua = new String(Files.readAllBytes(new ClassPathResource("seckill.lua").getFile().toPath()), "UTF-8");
        int i = 0;
        for (long time : new long[]{start-1,start,end-1,end}) {
            String fixed = lua.replace("local now = clock[1]*1000 + math.floor(clock[2]/1000)", "local now = " + time);
            String result = redis.execute(new DefaultRedisScript<>(fixed,String.class), SeckillActivity.userKeys(id,""+(100+i)),
                    "reserve",""+id,""+(100+i),""+(9007199254740993L+i));
            assertEquals(new String[]{"EARLY","NEW","NEW","ENDED"}[i++], result.split(":")[0]);
        }
        assertEquals("OLD:9007199254740994", activity.reserve(id,101,200));
        activity.close(id);
        activity.close(id);
        expectFailure(reserve(id,user),"秒杀库存暂不可用");
        assertThrows(IllegalStateException.class, () -> activity.initialize(id));
        assertEquals("3", redis.opsForValue().get(keys.get(1)));
        assertEquals(before, sends.size());
    }

    private void sendAndPause() throws Exception {
        Account user = login(45);
        for (String fault : new String[]{"sync","async"}) {
            long voucher = addVoucher("T04 " + fault);
            sendFault = fault;
            long id;
            try {
                id = success(reserve(voucher,user)).asLong();
            } finally {
                sendFault = "";
            }
            String key = "seckill:delivery:" + voucher;
            assertEquals("FAILED:IllegalStateException",redis.opsForHash().get(key,""+id));
            assertEquals(1L,activity.inspect(voucher).get("stockGap"));
            assertEquals(id,success(reserve(voucher,user)).asLong());
        }
        org.springframework.kafka.listener.MessageListenerContainer listener = listeners.getListenerContainer("seckill-v1");
        listener.pause();
        long voucher = success(request(HttpMethod.POST,"/voucher/seckill",merchant,voucherBody("T04 pause").put("stock",1))).asLong();
        ExecutorService pool = Executors.newFixedThreadPool(20);
        long order;
        long time;
        int before = sends.size();
        try {
            await(listener::isContainerPaused,10);
            List<Callable<Long>> calls = new ArrayList<>();
            for (int i=0;i<20;i++) calls.add(() -> success(reserve(voucher,user)).asLong());
            Set<Long> ids = new LinkedHashSet<>();
            for (Future<Long> f : pool.invokeAll(calls)) ids.add(f.get());
            assertEquals(1,ids.size());
            assertEquals(before+1,sends.size());
            order = ids.iterator().next();
            time = redis.opsForZSet().score("seckill:pending:" + voucher,""+order).longValue();
            await(() -> "SENT".equals(redis.opsForHash().get("seckill:delivery:" + voucher,""+order)),5);
            assertEquals(1L,activity.inspect(voucher).get("stockGap"));
            System.out.println("T04 paused: 20 requests, 1 send, gap=1");
        } finally {
            pool.shutdownNow();
            listener.resume();
        }
        await(() -> redis.opsForZSet().score("seckill:created:" + voucher,""+order) != null,10);
        assertEquals(0L,activity.inspect(voucher).get("stockGap"));
        assertEquals(order,success(reserve(voucher,user)).asLong());
        assertTrue(activity.update("delivery",voucher,user.id,order,time,"FAILED:late"));
        assertEquals("SENT",redis.opsForHash().get("seckill:delivery:" + voucher,""+order));
        assertEquals(before+1,sends.size());
        System.out.println("T04 resumed: gap=0, original order retained");
    }

    private void duplicates() throws Exception {
        Account user = login(42);
        long id = success(request(HttpMethod.POST, "/voucher/seckill", merchant, voucherBody("T03 last").put("stock",1))).asLong();
        ExecutorService pool = Executors.newFixedThreadPool(20);
        try {
            List<Callable<Long>> calls = new ArrayList<>();
            for (int i=0; i<20; i++) calls.add(() -> success(reserve(id,user)).asLong());
            Set<Long> ids = new LinkedHashSet<>();
            for (Future<Long> result : pool.invokeAll(calls)) ids.add(result.get());
            assertEquals(1,ids.size());
            assertEquals(1L, sends.stream().filter(m -> m.contains("\"voucherId\":\"" + id + "\"")
                    && m.contains("\"orderId\":\"" + ids.iterator().next() + "\"")).count());
            activity.initialize(id);
            assertEquals("0",redis.opsForValue().get(SECKILL_STOCK_KEY + id));
            assertEquals(1L,activity.inspect(id).get("stockGap"));
            System.out.println("T03 20 requests, distinct originals=" + ids.size());
        } finally {
            pool.shutdownNow();
        }
        for (int i=0; i<7; i++) {
            long voucher = addVoucher("T03 fault " + i);
            success(reserve(voucher,user));
            List<String> keys = SeckillActivity.keys(voucher);
            if (i==5) redis.delete(keys);
            else if (i==6) redis.opsForValue().set(keys.get(2),"wrong");
            else redis.delete(keys.get(i));
            int before = sends.size();
            expectFailure(reserve(voucher,user),"秒杀库存暂不可用");
            assertEquals(before, sends.size());
            assertThrows(IllegalStateException.class, () -> activity.initialize(voucher));
            Map<String,Object> report = activity.inspect(voucher);
            assertEquals("UNKNOWN",report.get("stockGap"));
            assertEquals(true,report.get("paused"));
            assertEquals(i==1 || i==5 ? null : "4",redis.opsForValue().get(keys.get(1)));
        }
    }
    private void mysqlRecovery() throws Exception {
        assertEquals(10, get("/shop-type/list", null).size());
        Account owner = login(165);
        verifyRecovery("mysql", "/shop-type/list", 38000, 30, () ->
                expectFailure(request(HttpMethod.GET,"/voucher-order/mine",owner,null),"暂时无法确认"));
        assertTrue(get("/voucher-order/mine",owner).path("items").isArray());
    }

    private void verifyRecovery(String dependency, String path, int outageMilliseconds, int recoverySeconds, Scenario duringOutage) {
        assertAll(
                () -> interruptAndRestore(dependency, path, outageMilliseconds, duringOutage),
                () -> {
                    await(() -> isSuccessful(path), recoverySeconds);
                    System.out.printf("REGRESSION RECOVERED: %s within %d seconds%n", dependency, recoverySeconds);
                }
        );
    }

    private void interruptAndRestore(String dependency, String path, int outageMilliseconds, Scenario duringOutage) throws Exception {
        try {
            docker("stop", dependency);
            assertAll(
                    () -> assertOutageResponse(dependency, outageMilliseconds, () -> request(HttpMethod.GET, path, null, null)),
                    duringOutage::run
            );
        } finally {
            docker("start", dependency);
        }
    }

    private void assertOutageResponse(String scenario, int deadline, java.util.function.Supplier<ResponseEntity<JsonNode>> action) {
        long start = System.nanoTime();
        ResponseEntity<JsonNode> response;
        try {
            response = action.get();
        } catch (ResourceAccessException failure) {
            long milliseconds = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            fail(scenario + " did not return an HTTP response within the client deadline (" + milliseconds + " ms)", failure);
            return;
        }
        long milliseconds = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        System.out.printf("REGRESSION OUTAGE: %s HTTP %d after %d ms%n", scenario, response.getStatusCodeValue(), milliseconds);
        assertTrue(milliseconds < deadline, "Dependency failure should complete within " + deadline + " ms");
        JsonNode body = response.getBody();
        assertTrue(response.getStatusCode().is5xxServerError()
                || (body != null && body.path("success").isBoolean() && !body.path("success").asBoolean()),
                "Dependency outage must return an explicit failure");
    }

    private void pausedBroker(long v) throws Exception {
        KafkaRegression kafka=new KafkaRegression(context);
        long before=kafka.offset();
        org.springframework.kafka.listener.MessageListenerContainer listener=listeners.getListenerContainer("seckill-v1");
        listener.start();
        try {
            await(() -> listener.getAssignedPartitions()!=null && !listener.getAssignedPartitions().isEmpty(),30);
            docker("pause","kafka");
            try {
                String event=kafka.reserve(v,850002);
                context.getBean(com.hmdp.service.impl.VoucherOrderServiceImpl.class)
                        .publish(v,81001L,850002,json.readTree(event).get("acceptedAt").asLong(),"0");
                Thread.sleep(500);
                assertEquals(1L,activity.inspect(v).get("stockGap"));
                assertEquals("PENDING",delivery(v,"850002"));
                System.out.println("T05 broker paused gap=1 PENDING offset="+before);
            } finally { docker("unpause","kafka"); }
            kafka.advanced(before);
            await(() -> "SENT".equals(delivery(v,"850002")),10);
            assertEquals(0L,activity.inspect(v).get("stockGap"));
            assertEquals(1,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id=850002",Integer.class).intValue());
            System.out.println("T05 broker resumed SENT gap=0 offset="+kafka.offset());
        } finally { listener.stop(); }
    }

    private Object delivery(long v,String field) {
        return redis.opsForHash().get("seckill:delivery:"+v,field);
    }

    private void retries(long v) throws Exception {
        SeckillRecovery job=context.getBean(SeckillRecovery.class);
        int start=sends.size();
        for (int i=0;i<4;i++) assertTrue(activity.reserve(v,81100+i,851000+i).startsWith("NEW:"));
        // Force ties without changing the original buyer/ID pairs.
        long stamp=redis.opsForZSet().score("seckill:pending:"+v,"851000").longValue();
        for (int i=1;i<4;i++) {
            redis.opsForZSet().add("seckill:pending:"+v,""+(851000+i),stamp);
            redis.opsForHash().put("seckill:records:"+v,""+(851000+i),(81100+i)+":"+v+":"+stamp);
        }
        assertThrows(IllegalArgumentException.class,()->job.command(""+v,"repair"));
        assertThrows(IllegalArgumentException.class,()->job.command(""+v,"terminate","851000","early"));
        assertThrows(IllegalArgumentException.class,()->job.command(""+v,"repair","850002","wrong"));
        Map<String,Object> snapshot=activity.inspect(v);
        assertTrue(job.command(""+v).contains("gap=4"));
        assertEquals(snapshot,activity.inspect(v));
        assertEquals(start,sends.size());
        assertNull(delivery(v,"851000:retries"));
        DefaultRedisScript<Long> clock=new DefaultRedisScript<>(
                "local t=redis.call('time'); return t[1]*1000+math.floor(t[2]/1000)",Long.class);
        await(()->redis.execute(clock,Collections.emptyList())>=stamp+300,5);
        sendFault="sync";
        ExecutorService pool=Executors.newFixedThreadPool(2);
        try {
            Future<?> first=pool.submit(()->job.scan(v));
            Future<?> second=pool.submit(()->job.scan(v));
            first.get(); second.get();
            for(int i=0;i<3;i++) job.scan(v);
            assertEquals(start+4,sends.size());
            assertFalse(activity.update("delivery",v,81100,851000,
                    redis.opsForZSet().score("seckill:pending:"+v,"851000").longValue(),"SENT"));
            for (int wait:new int[]{360,660,1260}) {
                Thread.sleep(wait);
                for(int i=0;i<3;i++) job.scan(v);
            }
            // JVM sleep and Redis TIME may progress at different rates on Docker Desktop.
            await(() -> {
                job.scan(v);
                for (int i=0;i<4;i++) if (!"LIMIT".equals(delivery(v,(851000+i)+":review"))) return false;
                return true;
            }, 5);
            assertEquals(start+12,sends.size());
            for(int i=0;i<4;i++) {
                assertEquals("LIMIT",delivery(v,(851000+i)+":review"));
                assertEquals("FAILED:IllegalStateException",delivery(v,(851000+i)+":error"));
            }
            System.out.println("T05 retry limit "+job.command(""+v));
            context.getBean(IVoucherOrderService.class).createVoucherOrder(order(v,851000,81100));
            for(int i=0;i<3;i++) job.scan(v);
            assertEquals(start+12,sends.size());
            assertNull(delivery(v,"851000:review"));
            assertNotNull(redis.opsForZSet().score("seckill:created:"+v,"851000"));
            assertEquals("COMPLETE",job.command(""+v,"terminate","851000","already_created"));
            assertEquals("RETRY_4",job.command(""+v,"repair","851001","manual"));
        } finally {
            pool.shutdownNow();
            sendFault="";
        }
        redis.delete("seckill:records:"+v);
        assertTrue(job.command(""+v).startsWith("UNKNOWN"));
        assertFalse(redis.hasKey("seckill:pause:"+v));
        job.scan(v);
        assertTrue(redis.hasKey("seckill:pause:"+v));
    }

    private static com.hmdp.entity.VoucherOrder order(long v,long id,long user) {
        return new com.hmdp.entity.VoucherOrder().setId(id).setUserId(user).setVoucherId(v);
    }

    private void abandoned(long v) throws Exception {
        KafkaRegression kafka=new KafkaRegression(context);
        kafka.reserve(v,853000);
        Process child=new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),
                "claim",""+v).redirectErrorStream(true).redirectOutput(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),
                "claim.log").toFile()).start();
        try {
            await(() -> "1".equals(delivery(v,"853000:retries")),70);
            assertEquals("PENDING",delivery(v,"853000"));
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
        Thread.sleep(350);
        long before=kafka.offset();
        org.springframework.kafka.listener.MessageListenerContainer listener=listeners.getListenerContainer("seckill-v1");
        listener.start();
        try {
            context.getBean(SeckillRecovery.class).scan(v);
            kafka.advanced(before);
            assertEquals("2",delivery(v,"853000:retries"));
            assertEquals(0L,activity.inspect(v).get("stockGap"));
            assertNotNull(redis.opsForZSet().score("seckill:created:"+v,"853000"));
            System.out.println("T05 abandoned claim=1 takeover=2 gap=0");
        } finally { listener.stop(); }
    }

    private void termination(long v) throws Exception {
        SeckillRecovery job=context.getBean(SeckillRecovery.class);
        KafkaRegression kafka=new KafkaRegression(context);
        String event=kafka.reserve(v,852000);
        String d="seckill:delivery:"+v;
        redis.opsForHash().put(d,"852000:review","NO_STOCK");
        assertEquals("RELEASED",job.command(""+v,"terminate","852000","confirmed"));
        assertEquals("ALREADY_RELEASED",job.command(""+v,"terminate","852000","again"));
        assertEquals("5",redis.opsForValue().get("seckill:stock:"+v));
        assertTrue(activity.reserve(v,81001,852001).startsWith("NEW:"));
        assertEquals("ALREADY_RELEASED",job.command(""+v,"repair","852000","again"));
        assertEquals("852001",redis.opsForHash().get("seckill:buyers:"+v,"81001"));
        org.springframework.kafka.listener.MessageListenerContainer listener=listeners.getListenerContainer("seckill-v1");
        listener.start();
        try {
            kafka.advanced(kafka.send("852000",event));
            assertEquals(0,database.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE id=852000",Integer.class).intValue());
            assertEquals("TERMINATED",json.readTree(kafka.read(com.hmdp.consumer.OrderQuarantine.DLT,7).get(6).value()).get("reason").asText());
        } finally { listener.stop(); }
        Process child=new ProcessBuilder(Paths.get(System.getProperty("java.home"),"bin","java.exe").toString(),
                "-Dfile.encoding=UTF-8","-cp",System.getProperty("java.class.path"),HmdpRegressionTest.class.getName(),
                "terminate",""+v).redirectErrorStream(true).redirectOutput(Paths.get(System.getenv("HMDP_REGRESSION_RUN_DIR"),
                "terminate.log").toFile()).start();
        try {
            await(() -> database.queryForObject("SELECT COUNT(*) FROM tb_seckill_order_result WHERE order_id=852001 AND result='TERMINATED'",Integer.class)==1,70);
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10,TimeUnit.SECONDS));
        }
        assertEquals(1L,activity.inspect(v).get("stockGap"));
        Thread.sleep(350);
        job.scan(v);
        assertEquals(0L,activity.inspect(v).get("stockGap"));
        assertEquals("voucher="+v+" mysql=5 redis=5 orders=0 gap=0",job.command(""+v));
        assertTrue(activity.reserve(v,81001,852002).startsWith("NEW:"));
        redis.opsForHash().put(d,"852002:review","CONFLICT");
        ExecutorService pool=Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.CyclicBarrier gate=new java.util.concurrent.CyclicBarrier(2);
            Future<String> a=pool.submit(()->{
                gate.await();
                try {return context.getBean(IVoucherOrderService.class).createVoucherOrder(order(v,852002,81001)).name();}
                catch (IVoucherOrderService.OrderRejected e) {return e.reason.name();}
            });
            Future<String> b=pool.submit(()->{gate.await();return job.command(""+v,"terminate","852002","race");});
            String winner=a.get(10,TimeUnit.SECONDS);
            String result=b.get(10,TimeUnit.SECONDS);
            assertTrue("CREATED".equals(winner)||"TERMINATED".equals(winner));
            assertEquals(winner,database.queryForObject("SELECT result FROM tb_seckill_order_result WHERE order_id=852002",String.class));
            assertEquals("CREATED".equals(winner)?"COMPLETE":"RELEASED",result);
            assertEquals(0L,activity.inspect(v).get("stockGap"));
            assertEquals("CREATED".equals(winner)?"4":"5",redis.opsForValue().get("seckill:stock:"+v));
            System.out.println("T05 late=TERMINATED race="+winner+" "+job.command(""+v));
        } finally { pool.shutdownNow(); }
    }

    private void docker(String action, String dependency) throws Exception {
        ProcessBuilder command = new ProcessBuilder("docker", action, project + "-" + dependency + "-1");
        Process process = command.inheritIO().start();
        if (!process.waitFor(45, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("Docker timed out: " + action + " " + dependency);
        }
        assertEquals(0, process.exitValue(), "Docker " + action + " " + dependency);
    }

    private boolean isSuccessful(String path) {
        try {
            ResponseEntity<JsonNode> response = recoveryHttp.getForEntity(BASE_URL + path, JsonNode.class);
            return response.getStatusCode().is2xxSuccessful() && response.getBody() != null
                    && response.getBody().path("success").asBoolean();
        } catch (ResourceAccessException failure) {
            return false;
        }
    }

    private static void await(Condition condition, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            if (condition.met()) {
                return;
            }
            Thread.sleep(200);
        }
        fail("Condition did not become true within " + seconds + " seconds");
    }

    private long addVoucher(String title) {
        return success(request(HttpMethod.POST, "/voucher/seckill", merchant, voucherBody(title))).asLong();
    }

    private ObjectNode voucherBody(String title) {
        LocalDateTime now = LocalDateTime.now();
        return json.createObjectNode().put("shopId", 1).put("title", title).put("type", 1)
                .put("payValue", 100).put("actualValue", 200).put("stock", 5)
                .put("beginTime", now.minusHours(1).toString()).put("endTime", now.plusHours(1).toString());
    }

    private ResponseEntity<JsonNode> reserve(long id, Account account) {
        return request(HttpMethod.POST, "/voucher-order/seckill/" + id, account, null);
    }

    private void follow(Account source, Account target, boolean enabled) {
        success(request(HttpMethod.PUT, "/follow/" + target.id + "/" + enabled, source, null));
    }

    private long publish(Account author, String title) {
        ObjectNode note = json.createObjectNode().put("shopId", 1).put("title", title).put("images", "").put("content", title);
        return success(request(HttpMethod.POST, "/blog", author, note)).asLong();
    }

    private Account login(int number) {
        String phone = phone(number);
        // 仅测试夹具缩短同号重登等待，不改变业务冷却时间。
        if (Boolean.TRUE.equals(redis.expire(LOGIN_COOLDOWN_KEY + phone, 1, TimeUnit.MILLISECONDS))) {
            try { await(() -> !redis.hasKey(LOGIN_COOLDOWN_KEY + phone), 3); }
            catch (InterruptedException ex) { throw new IllegalStateException(ex); }
        }
        String token = success(request(HttpMethod.POST, "/user/login", null, loginBody(phone, sendCode(phone)))).asText();
        assertFalse(token.isEmpty(), "Login must return a token");
        long id = get("/user/me", new Account(0, token)).path("id").asLong();
        assertTrue(id > 0);
        return new Account(id, token);
    }

    private String sendCode(String phone) {
        success(request(HttpMethod.POST, "/user/code?phone=" + phone, null, null));
        String code = redis.opsForValue().get(LOGIN_CODE_KEY + phone);
        assertTrue(code != null && code.matches("[0-9]{6}"), "Isolated Redis must contain a six-digit test code");
        return code;
    }

    private static String phone(int number) {
        return String.format(java.util.Locale.ROOT, "13890000%03d", number);
    }

    private ObjectNode loginBody(String phone, String code) {
        return json.createObjectNode().put("phone", phone).put("code", code);
    }

    private JsonNode get(String path, Account account) {
        return success(request(HttpMethod.GET, path, account, null));
    }

    private ResponseEntity<JsonNode> request(HttpMethod method, String path, Account account, JsonNode body) {
        HttpHeaders headers = new HttpHeaders();
        if (account != null) {
            headers.set("authorization", account.token);
        }
        return http.exchange(BASE_URL + path, method, new HttpEntity<>(body, headers), JsonNode.class);
    }

    private static JsonNode success(ResponseEntity<JsonNode> response) {
        assertEquals(200, response.getStatusCodeValue());
        JsonNode body = response.getBody();
        assertNotNull(body);
        assertTrue(body.path("success").asBoolean(), () -> body.path("errorMsg").asText());
        return body.path("data");
    }

    private static void expectFailure(ResponseEntity<JsonNode> response, String message) {
        assertEquals(200, response.getStatusCodeValue());
        JsonNode body = response.getBody();
        assertNotNull(body);
        assertTrue(body.path("success").isBoolean() && !body.path("success").booleanValue());
        assertTrue(body.path("errorMsg").asText().contains(message), () -> body.path("errorMsg").asText());
    }

    private static List<Long> ids(JsonNode array) {
        return StreamSupport.stream(array.spliterator(), false).map(item -> item.path("id").asLong()).collect(Collectors.toList());
    }

    private interface Scenario {
        void run() throws Exception;
    }

    private interface Condition {
        boolean met();
    }

    private static final class Account {
        private final long id;
        private final String token;

        private Account(long id, String token) {
            this.id = id;
            this.token = token;
        }
    }
}
