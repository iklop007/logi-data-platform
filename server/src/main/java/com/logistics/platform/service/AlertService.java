package com.logistics.platform.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

/**
 * 告警中心：统一记录实时链路 / 数仓任务 / 数据质量告警。
 * 生产环境对接 AlertManager / 钉钉机器人。
 */
@Service
public class AlertService {

    private final JdbcTemplate jdbc;

    public AlertService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void record(String source, String type, String level, String refId, String message) {
        jdbc.update("INSERT INTO alert_event(source, alert_type, level, ref_id, message, ts, status) "
                        + "VALUES (?,?,?,?,?,?, 'ACTIVE')",
                source, type, level, refId, message, LocalDateTime.now());
    }
}
