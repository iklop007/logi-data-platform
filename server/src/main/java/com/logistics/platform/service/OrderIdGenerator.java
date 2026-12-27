package com.logistics.platform.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 订单号生成器：延续库内最大订单号（避免与种子数据冲突）。
 * 惰性初始化：首次使用时才读取库内最大值，规避 Bean 初始化顺序影响。
 */
@Component
public class OrderIdGenerator {

    private static final long FLOOR = 2026122700001L;
    private final JdbcTemplate jdbc;
    private final AtomicLong seq = new AtomicLong();
    private volatile boolean inited = false;

    public OrderIdGenerator(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public long next() {
        if (!inited) {
            synchronized (this) {
                if (!inited) {
                    Long max = jdbc.queryForObject(
                            "SELECT COALESCE(MAX(order_id), 0) FROM ods_order_info", Long.class);
                    seq.set(Math.max(FLOOR, max == null ? FLOOR : max + 1));
                    inited = true;
                }
            }
        }
        return seq.incrementAndGet();
    }
}
