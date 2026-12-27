package com.logistics.platform.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 特征工程服务 —— 面向算法团队的特征库（Feature Store）。
 * 生产实现见 bigdata-jobs/spark/FeatureEngineeringJob.scala 与 bigdata-jobs/python/feature_analysis.py。
 *
 * 提供：
 *   1. 特征元数据目录（名称/类别/血缘/更新频率/覆盖率）；
 *   2. 在线特征样本（司机/车辆/时空维度），供模型训练与线上打分；
 *   3. 数据治理事项清单。
 */
@Service
public class FeatureService {

    private final JdbcTemplate jdbc;

    public FeatureService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** 特征目录 + 分类覆盖率统计。 */
    public Map<String, Object> catalog() {
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> features = jdbc.queryForList(
                "SELECT feature_id, feature_name, category, source_tables, "
                        + "compute_job, update_freq, coverage, data_type, description "
                        + "FROM feature_meta ORDER BY feature_id");
        out.put("features", features);
        out.put("categoryStats", jdbc.queryForList(
                "SELECT category, COUNT(*) cnt, ROUND(AVG(coverage), 4) avg_coverage FROM feature_meta GROUP BY category"));
        return out;
    }

    /** 在线特征样本（按维度）。 */
    public Map<String, Object> samples(String category) {
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> rows = new ArrayList<>();
        List<String> columns = new ArrayList<>();
        switch (category == null ? "" : category) {
            case "driver" -> {
                columns = List.of("driverId", "name", "level", "score", "ontime", "safety", "service", "efficiency", "active", "fatigue", "tags");
                rows.addAll(jdbc.queryForList(
                        "SELECT p.driver_id, p.driver_name name, l.level_name level, p.score, p.ontime_score ontime, "
                                + "p.safety_score safety, p.service_score service, p.efficiency_score efficiency, "
                                + "p.active_score active, p.fatigue_score fatigue, p.tags "
                                + "FROM ads_driver_profile p JOIN dim_driver_level l ON p.level_id=l.level_id ORDER BY p.score DESC LIMIT 30"));
            }
            case "vehicle" -> {
                columns = List.of("vehicleId", "plateNo", "type", "status", "mileageToday", "onlineMin", "orders", "overspeed");
                rows.addAll(jdbc.queryForList(
                        "SELECT v.vehicle_id, v.plate_no, t.type_name type, v.status, "
                                + "COALESCE(d.mileage_km,0) mileage_today, COALESCE(d.online_min,0) online_min, "
                                + "COALESCE(d.order_cnt,0) orders, COALESCE(d.overspeed_cnt,0) overspeed "
                                + "FROM dim_vehicle v JOIN dim_vehicle_type t ON v.type_id=t.type_id "
                                + "LEFT JOIN dws_vehicle_daily d ON d.vehicle_id=v.vehicle_id AND d.dt=CURRENT_DATE "
                                + "ORDER BY v.vehicle_id LIMIT 30"));
            }
            default -> { // 时空 / 货源热度
                columns = List.of("dt", "regionId", "regionName", "hotScore", "cargoCnt", "weightSum");
                rows.addAll(jdbc.queryForList(
                        "SELECT h.dt, h.region_id, r.region_name, h.hot_score, "
                                + "h.cargo_cnt, h.weight_sum "
                                + "FROM ads_cargo_hot h JOIN dim_region r ON h.region_id=r.region_id "
                                + "WHERE h.dt >= DATEADD('DAY', -6, CURRENT_DATE) ORDER BY h.dt DESC, h.region_id LIMIT 42"));
            }
        }
        out.put("category", category);
        out.put("columns", columns);
        out.put("rows", rows);
        return out;
    }

    public List<Map<String, Object>> governanceItems() {
        return jdbc.queryForList(
                "SELECT item_id, item_name, category, status, progress, owner, detail "
                        + "FROM governance_item ORDER BY item_id");
    }
}
