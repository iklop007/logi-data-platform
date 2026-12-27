package com.logistics.platform.controller;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 司机画像接口。 */
@RestController
@RequestMapping("/api/drivers")
public class DriverController {

    private final JdbcTemplate jdbc;

    public DriverController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** 司机列表（含画像评分概览）。 */
    @GetMapping
    public List<Map<String, Object>> list() {
        return jdbc.queryForList(
                "SELECT d.driver_id, d.driver_name, d.phone, d.level_id, "
                        + "l.level_name, d.work_years, d.specialty, d.rating, d.status, "
                        + "p.score, p.ontime_score, p.safety_score, p.service_score, "
                        + "p.efficiency_score, p.active_score, p.fatigue_score, "
                        + "COALESCE(s.order_cnt,0) today_orders, COALESCE(s.mileage_km,0) today_mileage_km "
                        + "FROM ods_driver_info d "
                        + "LEFT JOIN dim_driver_level l ON d.level_id=l.level_id "
                        + "LEFT JOIN ads_driver_profile p ON p.driver_id=d.driver_id "
                        + "LEFT JOIN dws_driver_daily s ON s.driver_id=d.driver_id AND s.dt=CURRENT_DATE "
                        + "ORDER BY p.score DESC NULLS LAST");
    }

    /** 司机详情：画像五维 + 标签 + 近 7 日行为趋势。 */
    @GetMapping("/{id}")
    public Map<String, Object> detail(@PathVariable int id) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("profile", jdbc.queryForMap(
                "SELECT p.*, d.work_years, d.specialty, d.rating, d.phone "
                        + "FROM ads_driver_profile p JOIN ods_driver_info d ON p.driver_id=d.driver_id WHERE p.driver_id=?", id));
        out.put("tags", jdbc.queryForList(
                "SELECT tag_name, tag_value, tag_type, weight FROM driver_tag WHERE driver_id=? ORDER BY weight DESC",
                id));
        out.put("trend7d", jdbc.queryForList(
                "SELECT dt, order_cnt, ROUND(ontime_rate*100,1) ontime_rate, rating_avg, "
                        + "active_min, overspeed_cnt, ROUND(mileage_km,1) mileage_km "
                        + "FROM dws_driver_daily WHERE driver_id=? AND dt >= DATEADD('DAY', -6, CURRENT_DATE) ORDER BY dt", id));
        return out;
    }

    /** 标签云统计（全部司机标签分布）。 */
    @GetMapping("/tags/distribution")
    public List<Map<String, Object>> tagDistribution() {
        return jdbc.queryForList(
                "SELECT tag_name \"name\", tag_type \"tagType\", COUNT(*) \"value\" FROM driver_tag "
                        + "GROUP BY tag_name, tag_type ORDER BY \"value\" DESC");
    }
}
