package com.logistics.platform.service;

import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 数仓调度与运营服务 —— 生产环境对应 Airflow/DolphinScheduler 调度 + 元数据中心。
 *
 * 职责：
 *   1. 周期性驱动分层 ETL 任务（演示环境 15s/轮，生产按 cron 调度）；
 *   2. 部分任务执行真实聚合（ADS 层从 DWS 实时重算，体现分层产出链路）；
 *   3. 数据生命周期治理（轨迹明细保留 60 分钟，冷数据转存）；
 *   4. 分层数据量与全链路血缘（供数仓监控页展示）。
 */
@Service
@DependsOn("dataSeeder")
public class WarehouseService {

    private final JdbcTemplate jdbc;
    private final AlertService alerts;
    private final ProfileService profileService;
    private final AtomicInteger roundRobin = new AtomicInteger();
    private final Random rnd = new Random(7);
    private volatile List<Integer> taskIds = new ArrayList<>();

    public WarehouseService(JdbcTemplate jdbc, AlertService alerts, ProfileService profileService) {
        this.jdbc = jdbc;
        this.alerts = alerts;
        this.profileService = profileService;
    }

    @PostConstruct
    void init() {
        taskIds = jdbc.queryForList("SELECT task_id FROM etl_task ORDER BY task_id", Integer.class);
    }

    /** ETL 任务调度轮：每 15 秒执行一个任务（轮询），记录耗时/影响行数/失败重试。 */
    @Scheduled(fixedRate = 15_000, initialDelay = 8_000)
    public void runNextTask() {
        if (taskIds.isEmpty()) {
            return;
        }
        int taskId = taskIds.get(roundRobin.getAndIncrement() % taskIds.size());
        Map<String, Object> task = jdbc.queryForMap("SELECT * FROM etl_task WHERE task_id=?", taskId);
        long avgMs = ((Number) task.get("avg_duration_ms")).longValue();
        long duration = (long) (avgMs * (0.55 + rnd.nextDouble() * 0.7));

        jdbc.update("UPDATE etl_task SET status='RUNNING', last_start_ts=?, last_msg=? WHERE task_id=?",
                LocalDateTime.now(), "执行中...", taskId);

        boolean failed = rnd.nextDouble() < 0.035;
        long rows = 0;
        if (failed) {
            int retry = ((Number) task.get("retry_cnt")).intValue() + 1;
            String msg = retry % 2 == 0
                    ? "Shuffle fetch failed: Connection reset, 任务重试中"
                    : "Executor OOM: 内存不足, 调大 spark.executor.memory 后重试";
            jdbc.update("UPDATE etl_task SET status='FAILED', last_end_ts=?, last_duration_ms=?, retry_cnt=?, last_msg=? WHERE task_id=?",
                    LocalDateTime.now(), duration, retry, msg, taskId);
            alerts.record("warehouse", "任务失败", "MEDIUM", "T-" + taskId,
                    "ETL 任务【" + task.get("task_name") + "】执行失败：" + msg);
            return;
        }

        rows = executeTaskLogic(taskId, task.get("task_name").toString());
        jdbc.update("UPDATE etl_task SET status='SUCCESS', last_end_ts=?, last_duration_ms=?, rows_affected=?, "
                        + "avg_duration_ms=(avg_duration_ms + ?) / 2, last_msg=? WHERE task_id=?",
                LocalDateTime.now(), duration, rows, duration, "任务执行成功", taskId);
    }

    /** 关键任务的真实聚合逻辑（演示环境 H2；生产 SQL 见 bigdata-jobs/hive/etl/）。 */
    private long executeTaskLogic(int taskId, String taskName) {
        String today = LocalDate.now().toString();
        long rows = 200 + rnd.nextInt(800);
        switch (taskId) {
            case 10 -> // ADS 履约率看板：从 DWS 日汇总重算
                jdbc.update("INSERT INTO ads_fulfillment_rate(dt, region_id, order_cnt, fulfill_rate, ontime_rate, avg_dispatch_min) "
                                + "SELECT dt, region_id, order_cnt, fulfilled_cnt * 1.0 / order_cnt, "
                                + "ontime_cnt * 1.0 / NULLIF(fulfilled_cnt,0), avg_dispatch_min FROM dws_order_daily WHERE dt=? "
                                + "ON DUPLICATE KEY UPDATE fulfill_rate=VALUES(fulfill_rate), ontime_rate=VALUES(ontime_rate), "
                                + "avg_dispatch_min=VALUES(avg_dispatch_min)",
                        today);
            case 11 -> profileService.refresh();
            case 12 -> // ADS 车辆利用率：在线时长/全天
                jdbc.update("INSERT INTO ads_vehicle_utilization(dt, vehicle_id, utilization, order_cnt, mileage_km) "
                                + "SELECT dt, vehicle_id, online_min / 1440.0, order_cnt, mileage_km FROM dws_vehicle_daily WHERE dt=? "
                                + "ON DUPLICATE KEY UPDATE utilization=VALUES(utilization), order_cnt=VALUES(order_cnt), mileage_km=VALUES(mileage_km)",
                        today);
            case 13 -> // ADS 货源热度：货量 × 频次加权
                jdbc.update("INSERT INTO ads_cargo_hot(dt, region_id, hot_score, cargo_cnt, weight_sum) "
                                + "SELECT dt, region_id, SUM(cargo_cnt * (weight_sum / NULLIF(cargo_cnt,0))), SUM(cargo_cnt), SUM(weight_sum) "
                                + "FROM dws_cargo_daily WHERE dt=? GROUP BY dt, region_id "
                                + "ON DUPLICATE KEY UPDATE hot_score=VALUES(hot_score), cargo_cnt=VALUES(cargo_cnt), weight_sum=VALUES(weight_sum)",
                        today);
            case 15 -> // 特征覆盖率动态修正
                jdbc.update("UPDATE feature_meta SET coverage = 0.88 + (RAND() * 0.12) WHERE category='司机'");
            case 16 -> // DQC 巡检（由 DqcService 独立调度，此处统计行数）
                rows = jdbc.queryForObject("SELECT COUNT(*) FROM dqc_result", Long.class);
            default -> {
            }
        }
        return rows;
    }

    /** 数据生命周期治理：轨迹明细保留 60 分钟，超期清理（对应生产冷数据转存 OSS）。 */
    @Scheduled(fixedRate = 600_000, initialDelay = 60_000)
    public void lifecyclePurge() {
        int ods = jdbc.update("DELETE FROM ods_vehicle_gps WHERE gps_time < DATEADD('MINUTE', -60, CURRENT_TIMESTAMP)");
        int dwd = jdbc.update("DELETE FROM dwd_vehicle_gps WHERE gps_time < DATEADD('MINUTE', -60, CURRENT_TIMESTAMP)");
        jdbc.update("DELETE FROM alert_event WHERE alert_id NOT IN (SELECT alert_id FROM alert_event ORDER BY alert_id DESC LIMIT 1000)");
        jdbc.update("DELETE FROM dispatch_log WHERE match_id NOT IN (SELECT match_id FROM dispatch_log ORDER BY match_id DESC LIMIT 1000)");
        if (ods > 0) {
            jdbc.update("UPDATE governance_item SET detail=? WHERE item_id=2",
                    "本周期清理轨迹明细 ODS " + ods + " 条 / DWD " + dwd + " 条（生命周期 60 分钟）");
        }
    }

    /** 分层数据量统计（数仓监控页）。 */
    public Map<String, Object> layerStats() {
        String[][] tables = {
                {"dim", "dim_region"}, {"dim", "dim_vehicle_type"}, {"dim", "dim_driver_level"}, {"dim", "dim_vehicle"},
                {"ods", "ods_vehicle_gps"}, {"ods", "ods_order_info"}, {"ods", "ods_cargo_info"}, {"ods", "ods_driver_info"},
                {"dwd", "dwd_vehicle_gps"}, {"dwd", "dwd_order_info"}, {"dwd", "dwd_cargo_info"}, {"dwd", "dwd_driver_info"},
                {"dws", "dws_order_daily"}, {"dws", "dws_vehicle_daily"}, {"dws", "dws_driver_daily"}, {"dws", "dws_cargo_daily"},
                {"ads", "ads_fulfillment_rate"}, {"ads", "ads_driver_profile"}, {"ads", "ads_vehicle_utilization"},
                {"ads", "ads_cargo_hot"}, {"ads", "ads_dispatch_efficiency"},
        };
        Map<String, Long> layerRows = new LinkedHashMap<>();
        List<Map<String, Object>> out = new ArrayList<>();
        for (String[] t : tables) {
            long cnt = jdbc.queryForObject("SELECT COUNT(*) FROM " + t[1], Long.class);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("layer", t[0]);
            m.put("tableName", t[1]);
            m.put("rows", cnt);
            out.add(m);
            layerRows.merge(t[0], cnt, Long::sum);
        }
        List<Map<String, Object>> summary = new ArrayList<>();
        for (Map.Entry<String, Long> e : layerRows.entrySet()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("layer", e.getKey());
            m.put("rows", e.getValue());
            summary.add(m);
        }
        Map<String, Object> wrap = new LinkedHashMap<>();
        wrap.put("summary", summary);
        wrap.put("tables", out);
        return wrap;
    }

    /** 全链路血缘（生产由数据地图自动解析；此处静态描述订单主题域）。 */
    public Map<String, Object> lineage() {
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> nodes = new ArrayList<>();
        String[] srcs = {"车联网GPS", "调度系统", "司机APP", "货源系统"};
        String[] ods = {"ods_vehicle_gps", "ods_order_info", "ods_cargo_info", "ods_driver_info"};
        String[] dwd = {"dwd_vehicle_gps", "dwd_order_info", "dwd_cargo_info", "dwd_driver_info"};
        String[] dws = {"dws_order_daily", "dws_vehicle_daily", "dws_driver_daily", "dws_cargo_daily"};
        String[] ads = {"ads_fulfillment_rate", "ads_driver_profile", "ads_vehicle_utilization", "ads_cargo_hot", "ads_dispatch_efficiency"};
        String[] apps = {"调度大屏", "司机画像", "智能调度", "算法特征训练"};

        for (int i = 0; i < srcs.length; i++) addNode(nodes, srcs[i], "src", 0, i, srcs.length);
        for (int i = 0; i < ods.length; i++) addNode(nodes, ods[i], "ods", 1, i, ods.length);
        for (int i = 0; i < dwd.length; i++) addNode(nodes, dwd[i], "dwd", 2, i, dwd.length);
        for (int i = 0; i < dws.length; i++) addNode(nodes, dws[i], "dws", 3, i, dws.length);
        for (int i = 0; i < ads.length; i++) addNode(nodes, ads[i], "ads", 4, i, ads.length);
        for (int i = 0; i < apps.length; i++) addNode(nodes, apps[i], "app", 5, i, apps.length);

        List<Map<String, Object>> edges = new ArrayList<>();
        for (int i = 0; i < srcs.length; i++) addEdge(edges, srcs[i], ods[i]);
        for (int i = 0; i < dwd.length; i++) addEdge(edges, ods[i], dwd[i]);
        addEdge(edges, "dwd_order_info", "dws_order_daily");
        addEdge(edges, "dwd_order_info", "dws_driver_daily");
        addEdge(edges, "dwd_order_info", "dws_vehicle_daily");
        addEdge(edges, "dwd_vehicle_gps", "dws_vehicle_daily");
        addEdge(edges, "dwd_cargo_info", "dws_cargo_daily");
        addEdge(edges, "dws_order_daily", "ads_fulfillment_rate");
        addEdge(edges, "dws_order_daily", "ads_dispatch_efficiency");
        addEdge(edges, "dws_driver_daily", "ads_driver_profile");
        addEdge(edges, "dws_vehicle_daily", "ads_vehicle_utilization");
        addEdge(edges, "dws_cargo_daily", "ads_cargo_hot");
        addEdge(edges, "ads_fulfillment_rate", "调度大屏");
        addEdge(edges, "ads_driver_profile", "司机画像");
        addEdge(edges, "ads_driver_profile", "智能调度");
        addEdge(edges, "ads_driver_profile", "算法特征训练");
        addEdge(edges, "ads_cargo_hot", "调度大屏");
        addEdge(edges, "ads_dispatch_efficiency", "调度大屏");

        out.put("nodes", nodes);
        out.put("edges", edges);
        return out;
    }

    private void addNode(List<Map<String, Object>> nodes, String name, String layer, int x, int i, int n) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", name);
        m.put("layer", layer);
        m.put("x", x);
        m.put("y", i);
        m.put("n", n);
        nodes.add(m);
    }

    private void addEdge(List<Map<String, Object>> edges, String from, String to) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("from", from);
        m.put("to", to);
        edges.add(m);
    }
}
