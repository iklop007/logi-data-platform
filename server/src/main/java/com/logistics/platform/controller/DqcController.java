package com.logistics.platform.controller;

import com.logistics.platform.service.DqcService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 数据质量接口。 */
@RestController
@RequestMapping("/api/dqc")
public class DqcController {

    private final JdbcTemplate jdbc;
    private final DqcService dqc;

    public DqcController(JdbcTemplate jdbc, DqcService dqc) {
        this.jdbc = jdbc;
        this.dqc = dqc;
    }

    @GetMapping("/rules")
    public List<Map<String, Object>> rules() {
        return jdbc.queryForList(
                "SELECT rule_id, rule_name, target_table, rule_type, "
                        + "expr, threshold, severity, enabled, description FROM dqc_rule ORDER BY rule_id");
    }

    @GetMapping("/results")
    public List<Map<String, Object>> results() {
        return dqc.recentResults(60);
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        return dqc.summary();
    }
}
