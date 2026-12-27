package com.logistics.platform.controller;

import com.logistics.platform.service.WarehouseService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 数仓监控接口（ETL 任务 + 分层数据量 + 血缘）。 */
@RestController
@RequestMapping("/api/warehouse")
public class WarehouseController {

    private final JdbcTemplate jdbc;
    private final WarehouseService warehouse;

    public WarehouseController(JdbcTemplate jdbc, WarehouseService warehouse) {
        this.jdbc = jdbc;
        this.warehouse = warehouse;
    }

    @GetMapping("/tasks")
    public List<Map<String, Object>> tasks() {
        return jdbc.queryForList(
                "SELECT task_id, task_name, layer, engine, schedule_cron, status, "
                        + "last_start_ts, last_end_ts, last_duration_ms, "
                        + "avg_duration_ms, rows_affected, retry_cnt, last_msg "
                        + "FROM etl_task ORDER BY task_id");
    }

    @GetMapping("/layer-stats")
    public Map<String, Object> layerStats() {
        return warehouse.layerStats();
    }

    @GetMapping("/lineage")
    public Map<String, Object> lineage() {
        return warehouse.lineage();
    }

    /** 任务耗时趋势（近 30 次执行记录，性能优化监控）。 */
    @GetMapping("/duration-trend")
    public List<Map<String, Object>> durationTrend() {
        return jdbc.queryForList(
                "SELECT task_id, task_name, layer, engine, avg_duration_ms, "
                        + "last_duration_ms FROM etl_task ORDER BY avg_duration_ms DESC");
    }
}
