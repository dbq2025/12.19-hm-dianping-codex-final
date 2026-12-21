package com.hmdp;

import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.*;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;

import java.util.concurrent.atomic.AtomicLong;

/** Local-only counter, with no additional database or Redis round trip. */
@Intercepts(@Signature(type = Executor.class, method = "query",
        args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}))
public final class BenchmarkSqlCounter implements Interceptor {
    final AtomicLong queries = new AtomicLong();

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        MappedStatement statement = (MappedStatement) invocation.getArgs()[0];
        if (statement.getId().endsWith("VoucherMapper.queryVoucherOfShop")) queries.incrementAndGet();
        return invocation.proceed();
    }
}
