package com.hmdp.service.cache;

import cn.hutool.json.JSONUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.hmdp.config.VoucherCacheProperties;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.utils.CacheClient;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.CACHE_VOUCHER_LIST_KEY;

@Service
public class VoucherListCacheService {
    @Resource private VoucherMapper voucherMapper;
    @Resource private CacheClient cacheClient;
    @Resource private VoucherCacheProperties cacheProperties;
    private Cache<Long, Entry> local;

    private static class Entry {
        final long started = System.nanoTime();
        List<Voucher> vouchers;
    }

    @PostConstruct
    public void initCache() {
        local = Caffeine.newBuilder().maximumSize(1000).expireAfter(new Expiry<Long, Entry>() {
            private long remaining(Entry entry) {
                return Math.max(0, Math.min(TimeUnit.SECONDS.toNanos(5),
                        cacheProperties.getExpireAfterWrite().toNanos()) - (System.nanoTime() - entry.started));
            }
            public long expireAfterCreate(Long key, Entry entry, long now) { return remaining(entry); }
            public long expireAfterUpdate(Long key, Entry entry, long now, long duration) { return remaining(entry); }
            public long expireAfterRead(Long key, Entry entry, long now, long duration) { return duration; }
        }).build();
    }

    public void invalidateLocal(long shopId) {
        local.invalidate(shopId);
    }

    public List<Voucher> getVoucherByShopId(Long shopId) {
        switch (cacheProperties.getMode().toLowerCase(Locale.ROOT)) {
            case "mysql": return loadFromDb(shopId);
            case "redis": return loadFromRedisThenDb(shopId);
            default: return local.get(shopId, id -> {
                Entry entry = new Entry();
                entry.vouchers = loadFromRedisThenDb(id);
                return entry;
            }).vouchers;
        }
    }

    private List<Voucher> loadFromRedisThenDb(Long shopId) {
        String json = cacheClient.load(CACHE_VOUCHER_LIST_KEY + shopId,
                () -> JSONUtil.toJsonStr(loadFromDb(shopId)),
                cacheProperties.getRedisTtl().toMillis(), TimeUnit.MINUTES.toMillis(2));
        return JSONUtil.toList(json, Voucher.class);
    }

    private List<Voucher> loadFromDb(Long shopId) {
        List<Voucher> vouchers = voucherMapper.queryVoucherOfShop(shopId);
        return vouchers == null ? Collections.emptyList() : vouchers;
    }
}
