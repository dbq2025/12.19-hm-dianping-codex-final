package com.hmdp;

import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.*;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Properties;

/** Counts actual mapper queries across the isolated JVMs only while a counter key exists. */
@Intercepts(@Signature(type=Executor.class, method="query",
        args={MappedStatement.class,Object.class,RowBounds.class,ResultHandler.class}))
public class CacheSqlCounter implements Interceptor {
    static volatile boolean enabled;
    private final StringRedisTemplate redis;

    public CacheSqlCounter(StringRedisTemplate redis) {
        this.redis=redis;
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        if(!enabled) return invocation.proceed();
        String id=((MappedStatement)invocation.getArgs()[0]).getId();
        String key=id.endsWith("ShopMapper.selectById") ? "test:t12:shop-sql" :
                id.endsWith("VoucherMapper.queryVoucherOfShop") ? "test:t12:voucher-sql" : null;
        if(key!=null && Boolean.TRUE.equals(redis.hasKey(key))) redis.opsForValue().increment(key);
        return invocation.proceed();
    }

    @Override public Object plugin(Object target) {return Plugin.wrap(target,this);}
    @Override public void setProperties(Properties properties) {}
}
