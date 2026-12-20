package com.hmdp.service;

import com.hmdp.utils.UserHolder;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ShopAccess {
    private final JdbcTemplate jdbc;

    public ShopAccess(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void requireOwner(Long shopId) {
        if (shopId == null || UserHolder.getUser() == null || !Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM tb_shop_merchant m JOIN tb_shop s ON s.id=m.shop_id " +
                        "WHERE m.user_id=? AND m.shop_id=?)", Boolean.class, UserHolder.getUser().getId(), shopId))) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "无权管理该门店");
        }
    }
}
