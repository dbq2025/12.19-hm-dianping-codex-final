package com.hmdp.config;

import com.hmdp.utils.LoginInterceptor;
import com.hmdp.utils.RefreshTokenInterceptor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import javax.annotation.Resource;

@Configuration
public class MvcConfig implements WebMvcConfigurer {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Value("${hmdp.session.minutes:30}")
    private long minutes;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        if (minutes < 1) throw new IllegalArgumentException("登录有效期必须为正数");
        // 登录拦截器
        registry.addInterceptor(new LoginInterceptor()).order(1);
        // token刷新的拦截器
        registry.addInterceptor(new RefreshTokenInterceptor(stringRedisTemplate, minutes)).addPathPatterns("/**").order(0);
    }
}
