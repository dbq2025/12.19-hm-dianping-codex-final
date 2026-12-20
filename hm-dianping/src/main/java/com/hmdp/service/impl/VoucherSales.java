package com.hmdp.service.impl;

import com.hmdp.entity.Voucher;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import java.util.*;

@Service
@RequiredArgsConstructor
public class VoucherSales {
    private final StringRedisTemplate redis;
    private final JdbcTemplate db;
    // One bounded read per batch. Never bootstrap or repair keys while displaying a list.
    private static final DefaultRedisScript<List> READ = new DefaultRedisScript<>(
        "local out={} local now=tonumber(redis.call('time')[1])*1000 "+
        "for i=1,#KEYS,9 do local a=KEYS[i] local state='待核对' local n=-1 "+
        "if redis.call('exists',KEYS[i+5],KEYS[i+6])==0 and "+
        "redis.call('exists',a,KEYS[i+1],KEYS[i+2],KEYS[i+3],KEYS[i+4],KEYS[i+7],KEYS[i+8])==7 then "+
        "local v=redis.call('hmget',a,'state','start','end') "+
        "if v[1]=='STAGED' then state='待开放' elseif v[1]=='OPEN' then "+
        "n=tonumber(redis.call('get',KEYS[i+1])) "+
        "if now<tonumber(v[2]) then state='预告' elseif now>=tonumber(v[3]) then state='已结束' "+
        "elseif n==0 then state='售罄' elseif n>0 then state='限时抢购' end end end "+
        "table.insert(out,state) table.insert(out,tostring(n)) end return out",List.class);

    public List<Map<String,Object>> display(List<Voucher> vouchers) {
        List<Map<String,Object>> rows = new ArrayList<>();
        for (Voucher v : vouchers) {
            Map<String,Object> row = new LinkedHashMap<>();
            row.put("id",v.getId());
            row.put("shopId",v.getShopId());
            row.put("title",v.getTitle());
            row.put("subTitle",v.getSubTitle());
            row.put("rules",v.getRules());
            row.put("payValue",v.getPayValue());
            row.put("actualValue",v.getActualValue());
            row.put("type",v.getType());
            row.put("beginTime",v.getBeginTime());
            row.put("endTime",v.getEndTime());
            rows.add(row);
        }
        decorate(rows);
        return rows;
    }

    public void decorate(List<Map<String,Object>> rows) {
        Map<Long,Map<String,Object>> sales = new LinkedHashMap<>();
        for (Map<String,Object> row : rows) {
            if (!"1".equals(String.valueOf(row.getOrDefault("status",1)))) row.put("saleStatus","已下架");
            else if ("0".equals(row.get("type").toString())) row.put("saleStatus","立即购买");
            else {
                row.put("saleStatus","待核对");
                sales.put(Long.valueOf(row.get("id").toString()),row);
            }
        }
        List<Long> ids = new ArrayList<>(sales.keySet());
        for (int offset=0;offset<ids.size();offset+=100) {
            List<Long> batch = ids.subList(offset,Math.min(offset+100,ids.size()));
            List<String> keys = new ArrayList<>();
            List<Map<String,Object>> ready = new ArrayList<>();
            db.query("SELECT voucher_id,init_state FROM tb_seckill_voucher WHERE voucher_id IN ("+
                    String.join(",",Collections.nCopies(batch.size(),"?"))+")",rs -> {
                long id=rs.getLong(1);
                Map<String,Object> row=sales.get(id);
                if ("PENDING".equals(rs.getString(2))) row.put("saleStatus","待初始化");
                if ("READY".equals(rs.getString(2))) {
                    keys.addAll(SeckillActivity.keys(id));
                    ready.add(row);
                }
            },batch.toArray());
            if (ready.isEmpty()) continue;
            try {
                List values=redis.execute(READ,keys);
                for (int i=0;i<ready.size();i++) {
                    int stock=Integer.parseInt(values.get(i*2+1).toString());
                    ready.get(i).put("saleStatus",values.get(i*2));
                    if (stock>=0) ready.get(i).put("stock",stock);
                }
            } catch (org.springframework.dao.DataAccessException ignored) {
                // Unknown remains disabled.
            }
        }
    }
}
