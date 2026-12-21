package com.hmdp.limiter.aop;

import com.hmdp.limiter.annotation.RateLimiter;
import com.hmdp.limiter.exception.RateLimitException;
import com.hmdp.utils.UserHolder;
import com.hmdp.observation.SeckillObservation;
import org.aspectj.lang.JoinPoint;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Before;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.server.ResponseStatusException;

import javax.servlet.http.HttpServletRequest;
import java.util.*;

@Aspect
@Component
public class RateLimiterAspect {
    private final StringRedisTemplate redis;
    private final SeckillObservation observation;
    private final long shopLimit, shopWindow, codeLimit, codeWindow, userLimit, userWindow, activityLimit, activityWindow;
    private static final DefaultRedisScript<List> SCRIPT = new DefaultRedisScript<>();
    static {
        SCRIPT.setLocation(new ClassPathResource("limiter.lua"));
        SCRIPT.setResultType(List.class);
    }

    public RateLimiterAspect(StringRedisTemplate redis, SeckillObservation observation,
            @Value("${hmdp.limiter.shop.limit:60}") long shopLimit,
            @Value("${hmdp.limiter.shop.window-ms:5000}") long shopWindow,
            @Value("${hmdp.limiter.code.limit:30}") long codeLimit,
            @Value("${hmdp.limiter.code.window-ms:60000}") long codeWindow,
            @Value("${hmdp.limiter.user.limit:5}") long userLimit,
            @Value("${hmdp.limiter.user.window-ms:5000}") long userWindow,
            @Value("${hmdp.limiter.activity.limit:2000}") long activityLimit,
            @Value("${hmdp.limiter.activity.window-ms:1000}") long activityWindow) {
        this.redis = redis;
        this.observation = observation;
        this.shopLimit = positive(shopLimit);
        this.shopWindow = positive(shopWindow);
        this.codeLimit = positive(codeLimit);
        this.codeWindow = positive(codeWindow);
        this.userLimit = positive(userLimit);
        this.userWindow = positive(userWindow);
        this.activityLimit = positive(activityLimit);
        this.activityWindow = positive(activityWindow);
    }

    private long positive(long value) {
        if (value <= 0 || value > Integer.MAX_VALUE) throw new IllegalArgumentException("Invalid limiter configuration");
        return value;
    }

    @Before("@annotation(rule)")
    public void check(JoinPoint point, RateLimiter rule) {
        String entry = rule.value();
        List<String> keys = new ArrayList<>();
        List<String> args = new ArrayList<>(Arrays.asList(UUID.randomUUID().toString(), ""));
        if ("seckill".equals(entry)) {
            if (UserHolder.getUser() == null) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
            long activity = (Long) point.getArgs()[0];
            quota(keys, args, "user:" + UserHolder.getUser().getId() + ":" + activity, userWindow, userLimit);
            quota(keys, args, "activity:" + activity, activityWindow, activityLimit);
        } else {
            HttpServletRequest request = ((ServletRequestAttributes) RequestContextHolder.currentRequestAttributes()).getRequest();
            String source = request.getRemoteAddr();
            if ("shop".equals(entry)) quota(keys, args, "shop:" + source, shopWindow, shopLimit);
            else if ("code".equals(entry)) quota(keys, args, "code:" + source, codeWindow, codeLimit);
            else throw new IllegalArgumentException("Unknown rate limit rule");
        }
        List result;
        int rejected;
        long wait;
        try {
            result = redis.execute(SCRIPT, keys, args.toArray(new String[0]));
            if (result == null || result.size() != 2) throw new IllegalStateException("Missing limiter result");
            rejected = ((Number) result.get(0)).intValue();
            wait = ((Number) result.get(1)).longValue();
            if (rejected < 0 || rejected > keys.size() || (rejected == 0 ? wait != 0 : wait <= 0))
                throw new IllegalStateException("Invalid limiter result");
        } catch (RuntimeException failure) {
            observation.count(entry, "unavailable");
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "服务暂不可用，请稍后再试");
        }
        if (rejected != 0) {
            observation.count(entry, "limited");
            observation.count(entry, "limited_" + ("seckill".equals(entry) ? (rejected == 1 ? "user" : "activity") : "source"));
            throw new RateLimitException(rule.message(), (wait + 999) / 1000);
        }
        observation.count(entry, "allow");
    }

    private void quota(List<String> keys, List<String> args, String key, long window, long limit) {
        keys.add("rate_limit:v2:" + key);
        args.add(Long.toString(window));
        args.add(Long.toString(limit));
    }
}
