package com.hmdp;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.IVoucherOrderService.Creation;
import com.hmdp.service.IVoucherOrderService.OrderRejected;
import com.hmdp.service.IVoucherOrderService.Rejection;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptStatementFailedException;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.IntFunction;

import static com.hmdp.service.IVoucherOrderService.Creation.*;
import static com.hmdp.service.IVoucherOrderService.Rejection.*;
import static org.junit.jupiter.api.Assertions.*;

/** Dedicated fixtures in the isolated regression schema. Never completes T01 orders. */
final class SeckillOrderRegression {
    private final JdbcTemplate db;
    private final IVoucherOrderService service;

    SeckillOrderRegression(JdbcTemplate db, IVoucherOrderService service) {
        this.db = db;
        this.service = service;
    }

    private void migrate() {
        db.execute((ConnectionCallback<Void>) connection -> {
            assertTrue(connection.getMetaData().getURL().startsWith("jdbc:mysql://127.0.0.1:13307/hmdp?"));
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("db/t02-precheck.sql"));
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("db/t02-migrate.sql"));
            return null;
        });
    }

    private void expectMigrationBlocked(String check) {
        ScriptStatementFailedException failure = assertThrows(ScriptStatementFailedException.class, this::migrate);
        assertEquals(3819, ((SQLException) failure.getCause()).getErrorCode());
        assertTrue(failure.getMessage().contains(check), failure.getMessage());
        System.out.println("T02 blocked migration at " + check);
    }

    void migration() {
        migrate();
        assertEquals(0, number("SELECT COUNT(*) FROM tb_seckill_order_result"));
        db.execute("ALTER TABLE tb_seckill_order_result DROP INDEX uk_seckill_buyer");
        try {
            expectMigrationBlocked("valid_result_schema");
        } finally {
            db.execute("ALTER TABLE tb_seckill_order_result ADD UNIQUE KEY uk_seckill_buyer(voucher_id,qualified_user)");
        }
        for (int i = 1; i <= 20; i++) {
            db.update("INSERT INTO tb_user(id,phone) VALUES(?,?)", 81000+i, "000000000"+(20+i));
        }
        activity(92001, 7);
        db.update("INSERT INTO tb_voucher(id,shop_id,title,pay_value,actual_value,type) VALUES(92002,1,'T02',1,2,0)");
        db.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id,status) VALUES " +
                "(71001,81001,92001,4),(71002,81001,92002,1),(71003,81001,92002,1),(71004,81002,92001,1)");
        migrate();
        migrate();
        reconcile(92001, 7, 2);
        assertEquals(0, number("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=92002"));
        assertEquals(REPLAY, create(71001,81001,92001));
        reject(LIMIT_REACHED, 71005,81001,92001);
        assertEquals(4, number("SELECT status FROM tb_voucher_order WHERE id=71001"));
        db.update("UPDATE tb_seckill_order_result SET user_id=81003 WHERE order_id=71004");
        try {
            reject(CONFLICT,71004,81002,92001);
            expectMigrationBlocked("valid_result_ownership");
        } finally {
            db.update("UPDATE tb_seckill_order_result SET user_id=81002 WHERE order_id=71004");
        }
        for (int voucher : new int[]{92001, 99999}) {
            db.update("INSERT INTO tb_voucher_order(id,user_id,voucher_id) VALUES(71006,81001,?)", voucher);
            try {
                reject(CONFLICT,71006,81001,voucher);
                expectMigrationBlocked("valid_order_history");
            } finally {
                db.update("DELETE FROM tb_voucher_order WHERE id=71006");
            }
        }
        reconcile(92001, 7, 2);
    }

    void replay() throws Exception {
        activity(92003, 3);
        activity(92004, 3);
        race(i -> order(72001,81001,92003), 1, REPLAY);
        assertEquals(REPLAY, create(72001,81001,92003));
        reject(CONFLICT,72001,81002,92003);
        reject(CONFLICT,72001,81001,92004);
        db.update("INSERT INTO tb_seckill_order_result(order_id,user_id,voucher_id,result,reason) VALUES " +
                "(72002,81002,92003,'TERMINATED','fixture'),(72003,81002,92003,'TERMINATED','fixture')");
        reject(TERMINATED,72002,81002,92003);
        assertEquals(2, number("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=92003 AND result='TERMINATED'"));
        reconcile(92003, 2, 1);
        reconcile(92004, 3, 0);
        assertEquals(CREATED, create(72004,81002,92003));
        reconcile(92003, 1, 2);
    }

    void competition() throws Exception {
        activity(92005, 20);
        activity(92006, 5);
        activity(92007, 0);
        race(i -> order(73000+i,81001,92005), 1, LIMIT_REACHED);
        reconcile(92005, 19, 1);
        race(i -> order(74000+i,81001+i,92006), 5, NO_STOCK);
        reject(NO_STOCK,75001,81001,92007);
        reject(INVALID_ACTIVITY,75002,81001,99999);
        reconcile(92006, 0, 5);
        reconcile(92007, 0, 0);
        assertEquals(0, number("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=99999"));
    }

    private void race(IntFunction<VoucherOrder> request, int winners, Object other) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(20);
        CyclicBarrier start = new CyclicBarrier(20);
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            VoucherOrder input = request.apply(i);
            tasks.add(() -> {
                start.await(5, TimeUnit.SECONDS);
                try {
                    return service.createVoucherOrder(input);
                } catch (OrderRejected failure) {
                    return failure.reason;
                }
            });
        }
        try {
            List<Future<Object>> results = pool.invokeAll(tasks, 15, TimeUnit.SECONDS);
            int created = 0;
            for (int i = 0; i < results.size(); i++) {
                Object outcome = results.get(i).get();
                VoucherOrder input = request.apply(i);
                if (outcome == CREATED) {
                    created++;
                    assertEquals(1, number("SELECT COUNT(*) FROM tb_voucher_order WHERE id=? AND user_id=? " +
                            "AND voucher_id=? AND status=1", input.getId(), input.getUserId(), input.getVoucherId()));
                } else {
                    assertEquals(other, outcome);
                }
            }
            assertEquals(winners, created);
            System.out.printf("T02 created=%d %s=%d%n", created, other, results.size()-created);
        } finally {
            pool.shutdownNow();
        }
    }

    void rollback() throws Exception {
        activity(92008, 2);
        db.execute("ALTER TABLE tb_voucher_order ADD CONSTRAINT t02_insert_failure CHECK (id<>76001)");
        try {
            expectSqlError(3819, 76001, 81001);
            reconcile(92008, 2, 0);
        } finally {
            db.execute("ALTER TABLE tb_voucher_order DROP CHECK t02_insert_failure");
        }
        assertEquals(CREATED, create(76001,81001,92008));
        reconcile(92008, 1, 1);

        try (Connection lock = db.getDataSource().getConnection(); Statement statement = lock.createStatement()) {
            lock.setAutoCommit(false);
            try {
                statement.executeQuery("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=92008 FOR UPDATE").close();
                expectSqlError(1205, 76002, 81002);
            } finally {
                lock.rollback();
            }
        }
        reconcile(92008, 1, 1);
        assertEquals(CREATED, create(76002,81002,92008));
        assertEquals(REPLAY, create(76002,81002,92008));
        reconcile(92008, 0, 2);
    }

    private void expectSqlError(int code, long id, long user) {
        DataAccessException error = assertThrows(DataAccessException.class, () -> create(id,user,92008));
        SQLException cause = (SQLException) error.getMostSpecificCause();
        assertEquals(code, cause.getErrorCode());
        System.out.println("T02 injected MySQL error=" + cause.getErrorCode());
    }

    private void activity(long id, int stock) {
        db.update("INSERT INTO tb_voucher(id,shop_id,title,pay_value,actual_value,type) VALUES(?,1,'T02',1,2,1)", id);
        db.update("INSERT INTO tb_seckill_voucher(voucher_id,stock,begin_time,end_time) " +
                "VALUES(?,?,NOW(),DATE_ADD(NOW(), INTERVAL 1 DAY))", id, stock);
    }

    private void reconcile(long voucher, int stock, int count) {
        int actual = number("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?", voucher);
        int orders = number("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", voucher);
        int results = number("SELECT COUNT(*) FROM tb_seckill_order_result WHERE voucher_id=? AND result='CREATED'", voucher);
        int matched = number("SELECT COUNT(*) FROM tb_seckill_order_result r JOIN tb_voucher_order o " +
                "ON r.order_id=o.id AND r.qualified_user=o.user_id AND r.voucher_id=o.voucher_id WHERE r.voucher_id=?", voucher);
        System.out.printf("T02 voucher=%d stock=%d orders=%d created=%d matched=%d%n", voucher, actual, orders, results, matched);
        assertEquals(stock, actual);
        assertEquals(count, orders);
        assertEquals(count, results);
        assertEquals(count, matched);
    }

    private int number(String sql, Object... args) {
        return db.queryForObject(sql, Integer.class, args);
    }

    private static VoucherOrder order(long id, long user, long voucher) {
        return new VoucherOrder().setId(id).setUserId(user).setVoucherId(voucher);
    }

    private Creation create(long id, long user, long voucher) {
        return service.createVoucherOrder(order(id,user,voucher));
    }

    private void reject(Rejection reason, long id, long user, long voucher) {
        assertEquals(reason, assertThrows(OrderRejected.class, () -> create(id,user,voucher)).reason);
    }
}
