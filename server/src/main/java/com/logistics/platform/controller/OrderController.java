package com.logistics.platform.controller;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 货源与订单接口。 */
@RestController
@RequestMapping("/api")
public class OrderController {

    private final JdbcTemplate jdbc;

    public OrderController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** 订单列表（支持状态过滤，默认最新 100 条）。 */
    @GetMapping("/orders")
    public List<Map<String, Object>> orders(@RequestParam(required = false) String status,
                                            @RequestParam(defaultValue = "100") int limit) {
        String sql = "SELECT order_id, cargo_id, region_id, region_name, "
                + "cargo_type, weight_t, amount, status, create_ts, accept_ts, "
                + "deliver_ts, vehicle_id, plate_no, driver_id, driver_name, "
                + "dispatch_score, eta_min, fulfill_min "
                + "FROM dwd_order_info ";
        if (status != null && !status.isBlank()) {
            sql += "WHERE status = '" + status.replace("'", "") + "' ";
        }
        sql += "ORDER BY create_ts DESC LIMIT " + Math.max(1, Math.min(limit, 500));
        return jdbc.queryForList(sql);
    }

    /** 货源列表（含待调度池，供智能调度交互）。 */
    @GetMapping("/cargos")
    public List<Map<String, Object>> cargos() {
        return jdbc.queryForList(
                "SELECT cargo_id, cargo_type, weight_t, region_id, "
                        + "region_name, origin, destination, amount, status, create_ts, deadline_ts "
                        + "FROM dwd_cargo_info ORDER BY CASE status WHEN '待调度' THEN 0 WHEN '已调度' THEN 1 ELSE 2 END, create_ts DESC LIMIT 100");
    }
}
