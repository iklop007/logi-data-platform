package com.logistics.platform.service;

import com.logistics.platform.sim.StreamJobs;
import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 数据质量中心（DQC）—— 生产实现见 bigdata-jobs/python/dqc_check.py。
 *
 * 五类质量规则（唯一性/完整性/准确性/一致性/时效性），每 60 秒巡检一轮：
 *   - 规则执行结果落 dqc_result，供质量趋势分析；
 *   - FAIL 触发 alert_event 告警（同规则 10 分钟冷却，避免告警风暴）；
 *   - 关键规则（时效 SLA/采集水位）联动数仓值班流程。
 */
@Service
@DependsOn("dataSeeder")
public class DqcService {

    private final JdbcTemplate jdbc;
    private final AlertService alerts;
    private final StreamJobs streamJobs;
    private final Map<Integer, Long> lastAlertTs = new ConcurrentHashMap<>();

    public DqcService(JdbcTemplate jdbc, AlertService alerts, StreamJobs streamJobs) {
        this.jdbc = jdbc;
        this.alerts = alerts;
        this.streamJobs = streamJobs;
    }

    @PostConstruct
    void init() {
        runAll();
    }

    @Scheduled(fixedRate = 60_000, initialDelay = 20_000)
    public void runAll() {
        jdbc.query("SELECT rule_id, rule_name, target_table, threshold, severity FROM dqc_rule WHERE enabled=1",
                rs -> {
                    int ruleId = rs.getInt("rule_id");
                    String ruleName = rs.getString("rule_name");
                    String table = rs.getString("target_table");
                    double threshold = rs.getDouble("threshold");
                    String severity = rs.getString("severity");
                    runRule(ruleId, ruleName, table, threshold, severity);
                });
    }

    private void runRule(int ruleId, String ruleName, String table, double threshold, String severity) {
        double metric;
        boolean fail;
        String msg;
        switch (ruleId) {
            case 1 -> { // 订单主键唯一性
                Map<String, Object> m = jdbc.queryForMap(
                        "SELECT COUNT(*) c, COUNT(DISTINCT order_id) d FROM ods_order_info");
                metric = ((Number) m.get("c")).longValue() - ((Number) m.get("d")).longValue();
                fail = metric > threshold;
                msg = "主键重复 " + (long) metric + " 条";
            }
            case 2 -> { // 订单宽表空值率
                Map<String, Object> m = jdbc.queryForMap(
                        "SELECT COUNT(*) c, SUM(CASE WHEN plate_no IS NULL OR driver_name IS NULL THEN 1 ELSE 0 END) n "
                                + "FROM dwd_order_info WHERE status IN ('已接单','装货中','运输中','已送达')");
                long c = ((Number) m.get("c")).longValue();
                long n = m.get("n") == null ? 0 : ((Number) m.get("n")).longValue();
                metric = c == 0 ? 0 : n * 1.0 / c;
                fail = metric > threshold;
                msg = "空值率 " + round4(metric);
            }
            case 3 -> { // GPS 速度异常率
                Map<String, Object> m = jdbc.queryForMap(
                        "SELECT COUNT(*) c, SUM(CASE WHEN speed_kmh < 0 OR speed_kmh > 150 THEN 1 ELSE 0 END) n "
                                + "FROM ods_vehicle_gps WHERE gps_time > DATEADD('MINUTE', -5, CURRENT_TIMESTAMP)");
                long c = ((Number) m.get("c")).longValue();
                long n = m.get("n") == null ? 0 : ((Number) m.get("n")).longValue();
                metric = c == 0 ? 0 : n * 1.0 / c;
                fail = metric > threshold;
                msg = "异常率 " + round4(metric);
            }
            case 4 -> { // 轨迹漂移点占比
                Map<String, Object> m = jdbc.queryForMap(
                        "SELECT COUNT(*) c, SUM(is_drift) n FROM dwd_vehicle_gps "
                                + "WHERE gps_time > DATEADD('MINUTE', -5, CURRENT_TIMESTAMP)");
                long c = ((Number) m.get("c")).longValue();
                long n = m.get("n") == null ? 0 : ((Number) m.get("n")).longValue();
                metric = c == 0 ? 0 : n * 1.0 / c;
                fail = metric > threshold;
                msg = "漂移占比 " + round4(metric) + "（清洗作业已自动打标剔除）";
            }
            case 5 -> { // 轨迹时间乱序率（来自实时清洗作业统计）
                metric = round4(streamJobs.disorderRate());
                fail = metric > threshold;
                msg = "乱序率 " + round4(metric) + "（共 " + streamJobs.disorderCount() + " 条，由水位线容忍）";
            }
            case 6 -> { // 订单金额合理性
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM dwd_order_info WHERE amount < 0 OR amount > 50000", Long.class);
                metric = n == null ? 0 : n;
                fail = metric > threshold;
                msg = "越界记录 " + (long) metric + " 条";
            }
            case 7 -> { // 订单状态合法性
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM dwd_order_info WHERE status NOT IN "
                                + "('待接单','已接单','装货中','运输中','已送达','调度失败')", Long.class);
                metric = n == null ? 0 : n;
                fail = metric > threshold;
                msg = "非法状态 " + (long) metric + " 条";
            }
            case 8 -> { // 调度时效 SLA：待接单超 60 秒
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM dwd_order_info WHERE status='待接单' "
                                + "AND TIMESTAMPDIFF(SECOND, create_ts, CURRENT_TIMESTAMP) > 60", Long.class);
                metric = n == null ? 0 : n;
                fail = metric > threshold;
                msg = fail ? "运力紧张：待接单超 60 秒订单 " + (long) metric + " 笔" : "排队订单 " + (long) metric + " 笔";
            }
            case 9 -> { // 冷链履约时效
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM dwd_order_info WHERE cargo_type='冷链' AND status='已送达' AND fulfill_min > 240",
                        Long.class);
                metric = n == null ? 0 : n;
                fail = metric > threshold;
                msg = "超时冷链订单 " + (long) metric + " 笔";
            }
            case 10 -> { // 轨迹采集量水位
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM ods_vehicle_gps WHERE gps_time > DATEADD('MINUTE', -5, CURRENT_TIMESTAMP)",
                        Long.class);
                metric = n == null ? 0 : n;
                fail = metric < threshold;
                msg = "近 5 分钟采集 " + (long) metric + " 条（水位 " + (long) threshold + "）";
            }
            default -> {
                return;
            }
        }

        jdbc.update("INSERT INTO dqc_result(rule_id, rule_name, target_table, status, metric_value, threshold, alert_msg, check_ts) "
                        + "VALUES (?,?,?,?,?,?,?,?)",
                ruleId, ruleName, table, fail ? "FAIL" : "PASS", metric, threshold, msg, LocalDateTime.now());
        jdbc.update("DELETE FROM dqc_result WHERE check_id NOT IN (SELECT check_id FROM dqc_result ORDER BY check_id DESC LIMIT 500)");

        if (fail) {
            long nowSec = System.currentTimeMillis() / 1000;
            Long last = lastAlertTs.get(ruleId);
            if (last == null || nowSec - last > 600) {
                lastAlertTs.put(ruleId, nowSec);
                alerts.record("dqc", ruleName, severity, table,
                        "DQC 规则【" + ruleName + "】不通过：" + msg);
            }
        }
    }

    private double round4(double v) {
        return Math.round(v * 10000) / 10000.0;
    }

    /** 质量总览：近 24h 通过率与各规则类型统计。 */
    public Map<String, Object> summary() {
        Map<String, Object> m = jdbc.queryForMap(
                "SELECT COUNT(*) total, SUM(CASE WHEN status='PASS' THEN 1 ELSE 0 END) pass FROM dqc_result");
        long total = ((Number) m.get("total")).longValue();
        long pass = m.get("pass") == null ? 0 : ((Number) m.get("pass")).longValue();
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        out.put("passRate", total == 0 ? 1.0 : Math.round(pass * 10000.0 / total) / 10000.0);
        out.put("total", total);
        out.put("pass", pass);
        out.put("fail", total - pass);
        out.put("byType", jdbc.queryForList(
                "SELECT r.rule_type AS rule_type, COUNT(*) total, SUM(CASE WHEN res.status='PASS' THEN 1 ELSE 0 END) pass "
                        + "FROM dqc_result res JOIN dqc_rule r ON res.rule_id=r.rule_id GROUP BY r.rule_type"));
        return out;
    }

    public List<Map<String, Object>> recentResults(int limit) {
        return jdbc.queryForList(
                "SELECT check_id, rule_id, rule_name, target_table, status, "
                        + "metric_value, threshold, alert_msg, check_ts "
                        + "FROM dqc_result ORDER BY check_id DESC LIMIT ?", limit);
    }
}
