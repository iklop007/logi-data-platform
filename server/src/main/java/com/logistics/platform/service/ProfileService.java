package com.logistics.platform.service;

import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 司机画像与标签服务 —— 生产实现见 bigdata-jobs/spark/DriverProfileJob.scala。
 *
 * 五维画像（基于 dws_driver_daily 近 7 日行为 + 实时状态）：
 *   准点 ontime / 安全 safety / 服务 service / 效率 efficiency / 活跃 active + 疲劳 fatigue
 * 标签体系四类：
 *   基础属性（新司机/老司机/专长）· 行为统计（安全标兵/高效司机/服务之星/准点大王）
 *   模型预测（疲劳预警）· 时空特征（区域偏好）
 * 产出：ads_driver_profile 宽表 + driver_tag 标签表，供调度打分与算法训练使用。
 */
@Service
@DependsOn("dataSeeder")
public class ProfileService {

    private final JdbcTemplate jdbc;

    public ProfileService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @PostConstruct
    void init() {
        refresh();
    }

    /** 每 60 秒刷新一次画像（生产为每日离线重算 + 实时增量修正）。 */
    @Scheduled(fixedRate = 60_000, initialDelay = 30_000)
    public void refresh() {
        List<Map<String, Object>> drivers = jdbc.queryForList(
                "SELECT driver_id, driver_name, work_years, specialty, rating, level_id FROM ods_driver_info ORDER BY driver_id");
        for (Map<String, Object> d : drivers) {
            computeProfile(d);
        }
    }

    private void computeProfile(Map<String, Object> d) {
        int driverId = ((Number) d.get("driver_id")).intValue();
        int workYears = ((Number) d.get("work_years")).intValue();
        String specialty = (String) d.get("specialty");
        double rating = ((Number) d.get("rating")).doubleValue();

        // 近 7 日行为统计（含今日实时增量）
        Map<String, Object> stat = jdbc.queryForMap(
                "SELECT COALESCE(SUM(order_cnt),0) orders, COALESCE(AVG(ontime_rate),0.9) ontime, "
                        + "COALESCE(AVG(rating_avg),?) rating, COALESCE(SUM(active_min),0) active, "
                        + "COALESCE(SUM(overspeed_cnt),0) overspeed, COALESCE(SUM(mileage_km),0) mileage "
                        + "FROM dws_driver_daily WHERE driver_id=?",
                rating, driverId);
        double orders = ((Number) stat.get("orders")).doubleValue();
        double ontime = ((Number) stat.get("ontime")).doubleValue();
        double activeMin = ((Number) stat.get("active")).doubleValue();
        double overspeed = ((Number) stat.get("overspeed")).doubleValue();

        // 五维评分（0~100）
        double ontimeScore = clamp(Math.round(ontime * 100 * 10) / 10.0, 40, 100);
        double safetyScore = clamp(Math.round((100 - overspeed * 3) * 10) / 10.0, 40, 100);
        double serviceScore = clamp(Math.round(rating * 20 * 10) / 10.0, 40, 100);
        double efficiencyScore = clamp(Math.round((Math.min(100, orders / 7 * 15 + 40)) * 10) / 10.0, 40, 100);
        double activeScore = clamp(Math.round((activeMin / (7 * 480.0) * 100) * 10) / 10.0, 30, 100);
        double fatigueScore = clamp(Math.round((activeMin / (7 * 480.0) * 100) * 10) / 10.0, 20, 100);

        double score = Math.round((0.30 * ontimeScore + 0.25 * safetyScore + 0.20 * serviceScore
                + 0.15 * efficiencyScore + 0.10 * activeScore) * 10) / 10.0;
        int levelId = score >= 90 ? 4 : score >= 80 ? 3 : score >= 60 ? 2 : 1;

        // 标签打标
        List<String[]> tags = new ArrayList<>();
        tags.add(new String[]{"基础属性", workYears < 2 ? "新司机" : workYears >= 8 ? "老司机" : "成长期", specialty, "0.9"});
        if (specialty.contains("冷链")) {
            tags.add(new String[]{"基础属性", "冷链专长", "冷链专线", "1.0"});
        }
        if (safetyScore >= 95) {
            tags.add(new String[]{"行为统计", "安全标兵", "安全评分≥95", "0.95"});
        }
        if (efficiencyScore >= 85) {
            tags.add(new String[]{"行为统计", "高效司机", "效率评分≥85", "0.9"});
        }
        if (serviceScore >= 92) {
            tags.add(new String[]{"行为统计", "服务之星", "服务评分≥92", "0.9"});
        }
        if (ontimeScore >= 95) {
            tags.add(new String[]{"行为统计", "准点大王", "准点率≥95%", "0.9"});
        }
        if (fatigueScore >= 85) {
            tags.add(new String[]{"模型预测", "疲劳预警", "在线时长超阈值", "0.95"});
        }
        if (overspeed >= 5) {
            tags.add(new String[]{"行为统计", "超速关注", "近7日超速" + (int) overspeed + "次", "0.85"});
        }
        // 时空特征：区域偏好（今日累计订单最多的园区）
        String pref = jdbc.queryForObject(
                "SELECT region_id FROM dws_order_daily WHERE dt=? AND region_id IS NOT NULL GROUP BY region_id "
                        + "ORDER BY SUM(order_cnt) DESC LIMIT 1",
                String.class, LocalDate.now().toString());
        tags.add(new String[]{"时空特征", "常驻区域", pref == null ? "城东物流园" : "园区#" + pref, "0.8"});

        // 落库：画像宽表 + 标签表 + 维度等级联动
        String tagNames = String.join(",", tags.stream().map(t -> t[1]).toList());
        jdbc.update("INSERT INTO ads_driver_profile(driver_id, driver_name, level_id, score, ontime_score, safety_score, "
                        + "service_score, efficiency_score, active_score, fatigue_score, tags, update_ts) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) "
                        + "ON DUPLICATE KEY UPDATE level_id=VALUES(level_id), score=VALUES(score), ontime_score=VALUES(ontime_score), "
                        + "safety_score=VALUES(safety_score), service_score=VALUES(service_score), efficiency_score=VALUES(efficiency_score), "
                        + "active_score=VALUES(active_score), fatigue_score=VALUES(fatigue_score), tags=VALUES(tags), update_ts=VALUES(update_ts)",
                driverId, d.get("driver_name"), levelId, score, ontimeScore, safetyScore,
                serviceScore, efficiencyScore, activeScore, fatigueScore, tagNames, LocalDateTime.now());
        jdbc.update("DELETE FROM driver_tag WHERE driver_id=?", driverId);
        for (String[] t : tags) {
            jdbc.update("INSERT INTO driver_tag(driver_id, tag_name, tag_value, tag_type, weight) VALUES (?,?,?,?,?)",
                    driverId, t[1], t[2], t[0], Double.parseDouble(t[3]));
        }
        jdbc.update("UPDATE ods_driver_info SET level_id=? WHERE driver_id=?", levelId, driverId);
        jdbc.update("UPDATE dwd_driver_info SET level_id=?, level_name=? WHERE driver_id=?",
                levelId, levelName(levelId), driverId);
    }

    private double clamp(double v, double min, double max) {
        return Math.max(min, Math.min(max, v));
    }

    private String levelName(int levelId) {
        return switch (levelId) {
            case 4 -> "金牌";
            case 3 -> "资深";
            case 2 -> "熟练";
            default -> "初级";
        };
    }
}
