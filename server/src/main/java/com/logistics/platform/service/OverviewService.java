package com.logistics.platform.service;

import com.logistics.platform.sim.PipelineMetricsStore;
import com.logistics.platform.sim.RealtimeState;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 总览服务：面向"数据总览"大屏的 KPI 与图表数据聚合。
 */
@Service
public class OverviewService {

    private final JdbcTemplate jdbc;
    private final RealtimeState state;
    private final PipelineMetricsStore metrics;

    public OverviewService(JdbcTemplate jdbc, RealtimeState state, PipelineMetricsStore metrics) {
        this.jdbc = jdbc;
        this.state = state;
        this.metrics = metrics;
    }

    /** 核心 KPI 指标卡。 */
    public Map<String, Object> kpi() {
        String today = LocalDate.now().toString();
        String yesterday = LocalDate.now().minusDays(1).toString();

        Map<String, Object> out = new LinkedHashMap<>();
        // 今日订单量（实时累计）
        Map<String, Object> orders = jdbc.queryForMap(
                "SELECT COALESCE(SUM(order_cnt),0) today_orders, COALESCE(SUM(fulfilled_cnt),0) fulfilled, "
                        + "COALESCE(SUM(amount_sum),0) amount "
                        + "FROM dws_order_daily WHERE dt=?", today);
        long todayOrders = ((Number) orders.get("today_orders")).longValue();
        long fulfilled = ((Number) orders.get("fulfilled")).longValue();
        double fulfillRate = todayOrders == 0 ? 1.0 : Math.round(fulfilled * 10000.0 / todayOrders) / 10000.0;
        out.put("todayOrders", todayOrders);
        out.put("fulfillRate", fulfillRate);
        out.put("todayAmount", Math.round(((Number) orders.get("amount")).doubleValue() * 100) / 100.0);

        // 昨日订单（环比）
        Long yOrders = jdbc.queryForObject("SELECT COALESCE(SUM(order_cnt),0) FROM dws_order_daily WHERE dt=?", Long.class, yesterday);
        out.put("yesterdayOrders", yOrders == null ? 0 : yOrders);
        out.put("orderDelta", todayOrders - (yOrders == null ? 0 : yOrders));

        // 在线车辆
        long online = state.all().stream().filter(v -> !"离线".equals(v.status)).count();
        long working = state.all().stream().filter(v -> "运输中".equals(v.status) || "装货中".equals(v.status)).count();
        out.put("onlineVehicles", online);
        out.put("workingVehicles", working);

        // 今日里程（车辆日汇总 + 实时增量）
        Double mileage = jdbc.queryForObject(
                "SELECT COALESCE(SUM(mileage_km),0) FROM dws_vehicle_daily WHERE dt=?", Double.class, today);
        double liveMileage = state.all().stream().mapToDouble(v -> v.todayMileageKm).sum();
        out.put("todayMileage", Math.round((mileage == null ? 0 : mileage + liveMileage) * 100) / 100.0);

        // 实时消息速率（链路总吞吐）
        long msgRate = metrics.topics().values().stream().mapToLong(t -> t.lastRate).sum();
        out.put("msgRate", msgRate);

        // 数仓任务成功率（最近一轮）
        Map<String, Object> taskStat = jdbc.queryForMap(
                "SELECT COUNT(*) total, SUM(CASE WHEN status='SUCCESS' THEN 1 ELSE 0 END) succ FROM etl_task");
        long tTotal = ((Number) taskStat.get("total")).longValue();
        long tSucc = taskStat.get("succ") == null ? 0 : ((Number) taskStat.get("succ")).longValue();
        out.put("taskSuccessRate", tTotal == 0 ? 1.0 : Math.round(tSucc * 10000.0 / tTotal) / 10000.0);

        // DQC 通过率（近 24h）
        Map<String, Object> dqc = jdbc.queryForMap(
                "SELECT COUNT(*) total, SUM(CASE WHEN status='PASS' THEN 1 ELSE 0 END) pass FROM dqc_result");
        long dTotal = ((Number) dqc.get("total")).longValue();
        long dPass = dqc.get("pass") == null ? 0 : ((Number) dqc.get("pass")).longValue();
        out.put("dqcPassRate", dTotal == 0 ? 1.0 : Math.round(dPass * 10000.0 / dTotal) / 10000.0);

        // 当前活跃告警
        Long activeAlerts = jdbc.queryForObject(
                "SELECT COUNT(*) FROM alert_event WHERE status='ACTIVE' AND ts > DATEADD('HOUR', -24, CURRENT_TIMESTAMP)", Long.class);
        out.put("activeAlerts", activeAlerts == null ? 0 : activeAlerts);
        return out;
    }

    /** 近 7 日订单趋势。 */
    public List<Map<String, Object>> orderTrend() {
        return jdbc.queryForList(
                "SELECT dt, SUM(order_cnt) orders, SUM(fulfilled_cnt) fulfilled, "
                        + "SUM(ontime_cnt) ontime, ROUND(SUM(amount_sum),2) amount "
                        + "FROM dws_order_daily WHERE dt >= DATEADD('DAY', -6, CURRENT_DATE) GROUP BY dt ORDER BY dt");
    }

    /** 订单状态分布（全量宽表）。 */
    public List<Map<String, Object>> orderStatus() {
        return jdbc.queryForList(
                "SELECT status \"name\", COUNT(*) \"value\" FROM dwd_order_info GROUP BY status ORDER BY \"value\" DESC");
    }

    /** 区域货源热度（今日 + 近 7 日对比）。 */
    public List<Map<String, Object>> regionHot() {
        return jdbc.queryForList(
                "SELECT r.region_id, r.region_name, "
                        + "COALESCE(t.cargo_cnt,0) today_cargo, COALESCE(t.weight_sum,0) today_weight, "
                        + "COALESCE(h.hot_score,0) hot_score "
                        + "FROM dim_region r "
                        + "LEFT JOIN (SELECT region_id, SUM(cargo_cnt) cargo_cnt, SUM(weight_sum) weight_sum FROM dws_cargo_daily "
                        + "            WHERE dt=CURRENT_DATE GROUP BY region_id) t ON r.region_id=t.region_id "
                        + "LEFT JOIN (SELECT region_id, SUM(hot_score) hot_score FROM ads_cargo_hot "
                        + "            WHERE dt=CURRENT_DATE GROUP BY region_id) h ON r.region_id=h.region_id "
                        + "ORDER BY r.region_id");
    }

    /** 车辆类型分布。 */
    public List<Map<String, Object>> vehicleTypes() {
        return jdbc.queryForList(
                "SELECT t.type_name \"name\", COUNT(*) \"value\" FROM dim_vehicle v "
                        + "JOIN dim_vehicle_type t ON v.type_id=t.type_id GROUP BY t.type_name ORDER BY \"value\" DESC");
    }

    /** 车队实时状态分布。 */
    public List<Map<String, Object>> fleetStatus() {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (RealtimeState.VehicleState v : state.all()) {
            counts.merge(v.status, 1, Integer::sum);
        }
        return counts.entrySet().stream()
                .map(e -> Map.<String, Object>of("name", e.getKey(), "value", e.getValue()))
                .toList();
    }

    /** 实时告警列表。 */
    public List<Map<String, Object>> alerts(int limit) {
        return jdbc.queryForList(
                "SELECT alert_id, source, alert_type, level, ref_id, message, ts, status "
                        + "FROM alert_event ORDER BY alert_id DESC LIMIT ?", limit);
    }
}
