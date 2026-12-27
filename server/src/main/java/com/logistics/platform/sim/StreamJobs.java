package com.logistics.platform.sim;

import com.logistics.platform.service.AlertService;
import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 实时流处理作业集 —— 演示环境中的 Flink DataStream 作业等价物。
 * 各作业订阅 EventBus topic 完成流式计算，与生产 Flink 作业一一对应
 * （生产实现见 bigdata-jobs/flink/，组织方式与这里保持同构）：
 *
 *   OdsGpsSinkJob        轨迹流落 ODS（Flink → Hive/StarRocks）
 *   GpsCleanJob          轨迹清洗：速度校验/漂移检测/乱序统计 → DWD
 *   OverspeedAlertJob    超速告警（状态算子：单车辆冷却窗口）
 *   OrderStateJob        订单状态流转 → 宽表更新 + DWS 汇总
 *   WindowAggJob         10s/60s 窗口聚合（等价于 Flink Window 输出）
 */
@Component
public class StreamJobs {

    private final JdbcTemplate jdbc;
    private final EventBus bus;
    private final PipelineMetricsStore metrics;
    private final AlertService alerts;

    /** 漂移检测阈值：相邻点位移超过 0.6km 判定为漂移（正常行驶每秒位移 < 0.25km）。 */
    private static final double DRIFT_THRESHOLD_KM = 0.6;
    /** 超速告警冷却（秒/车），避免告警风暴。 */
    private static final int OVERSPEED_COOLDOWN_SEC = 90;
    private static final int DRIFT_ALERT_COOLDOWN_SEC = 120;

    /** 单车辆最近轨迹点（漂移/乱序检测状态，等价于 Flink KeyedState）。 */
    private final Map<Integer, GpsCleanJob.LastPoint> lastPoints = new ConcurrentHashMap<>();
    private final Map<Integer, Long> overspeedCool = new ConcurrentHashMap<>();
    private final Map<Integer, Long> driftCool = new ConcurrentHashMap<>();
    private final GpsCleanJob gpsCleanJob = new GpsCleanJob();

    public StreamJobs(JdbcTemplate jdbc, EventBus bus, PipelineMetricsStore metrics, AlertService alerts) {
        this.jdbc = jdbc;
        this.bus = bus;
        this.metrics = metrics;
        this.alerts = alerts;
    }

    @PostConstruct
    void register() {
        bus.subscribe("ods.vehicle.gps", new OdsGpsSinkJob());
        bus.subscribe("ods.vehicle.gps", gpsCleanJob);
        bus.subscribe("ods.vehicle.gps", new OverspeedAlertJob());
        bus.subscribe("ods.vehicle.gps", new WindowAggJob());
        bus.subscribe("ods.order.event", new OrderStateJob());
    }

    // ------------------------------------------------------------------ 作业实现

    /** 1. ODS 落库：轨迹流原始落盘（对应 Flink Hive Sink）。 */
    class OdsGpsSinkJob implements EventBus.Handler {
        @Override
        public void handle(String topic, Map<String, Object> e) {
            jdbc.update("INSERT INTO ods_vehicle_gps(vehicle_id, lng, lat, speed_kmh, direction, geohash, gps_time, src_topic, raw_flag) "
                            + "VALUES (?,?,?,?,?,?,?,?,?)",
                    ((Number) e.get("vehicleId")).intValue(), (Double) e.get("lng"), (Double) e.get("lat"),
                    (Double) e.get("speedKmh"), (Double) e.get("direction"), (String) e.get("geohash"),
                    LocalDateTime.parse((String) e.get("ts")), "ods.vehicle.gps", (String) e.get("rawFlag"));
        }
    }

    /** 2. 轨迹清洗：速度校验 + 漂移检测 + 乱序统计 → DWD（对应 Flink 清洗作业）。 */
    class GpsCleanJob implements EventBus.Handler {

        private final AtomicLong disorderCnt = new AtomicLong();
        private final AtomicLong totalCnt = new AtomicLong();
        private final AtomicLong dwdSeq = new AtomicLong();

        static class LastPoint {
            double lng, lat, speed;
            LocalDateTime ts;
        }

        @Override
        public void handle(String topic, Map<String, Object> e) {
            int vehicleId = ((Number) e.get("vehicleId")).intValue();
            double lng = (Double) e.get("lng");
            double lat = (Double) e.get("lat");
            double speed = (Double) e.get("speedKmh");
            LocalDateTime ts = LocalDateTime.parse((String) e.get("ts"));
            totalCnt.incrementAndGet();

            boolean speedValid = speed >= 0 && speed <= 150;
            boolean drift = false;
            boolean disorder = false;

            LastPoint prev = lastPoints.get(vehicleId);
            if (prev != null) {
                double d = com.logistics.platform.util.GeoUtil.distanceKm(prev.lat, prev.lng, lat, lng);
                drift = d > DRIFT_THRESHOLD_KM;
                disorder = ts.isBefore(prev.ts);
            }
            LastPoint lp = new LastPoint();
            lp.lng = lng;
            lp.lat = lat;
            lp.speed = speed;
            lp.ts = ts;
            lastPoints.put(vehicleId, lp);
            if (disorder) {
                disorderCnt.incrementAndGet();
            }

            int isValid = (speedValid && !drift) ? 1 : 0;
            jdbc.update("INSERT INTO dwd_vehicle_gps(gps_id, vehicle_id, lng, lat, speed_kmh, direction, geohash, gps_time, is_drift, is_valid) "
                            + "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    dwdSeq.incrementAndGet(), vehicleId, lng, lat, speed,
                    (Double) e.get("direction"), (String) e.get("geohash"), ts, drift ? 1 : 0, isValid);

            // 漂移点告警（带冷却，等价于告警去重）
            if (drift) {
                long nowSec = System.currentTimeMillis() / 1000;
                Long last = driftCool.get(vehicleId);
                if (last == null || nowSec - last > DRIFT_ALERT_COOLDOWN_SEC) {
                    driftCool.put(vehicleId, nowSec);
                    alerts.record("flink", "轨迹漂移", "MEDIUM", "V-" + vehicleId,
                            "车辆 " + e.get("plate") + " 检测到轨迹漂移点，已打标剔除（时空数据清洗）");
                }
            }
        }

        double disorderRate() {
            long t = totalCnt.get();
            return t == 0 ? 0 : disorderCnt.get() * 1.0 / t;
        }

        long disorderCount() {
            return disorderCnt.get();
        }
    }

    /** 3. 超速告警：speed > 100km/h 触发（冷却窗口去重）。 */
    class OverspeedAlertJob implements EventBus.Handler {
        @Override
        public void handle(String topic, Map<String, Object> e) {
            double speed = (Double) e.get("speedKmh");
            if (speed <= 100) {
                return;
            }
            int vehicleId = ((Number) e.get("vehicleId")).intValue();
            long nowSec = System.currentTimeMillis() / 1000;
            Long last = overspeedCool.get(vehicleId);
            if (last != null && nowSec - last < OVERSPEED_COOLDOWN_SEC) {
                return;
            }
            overspeedCool.put(vehicleId, nowSec);
            alerts.record("flink", "超速告警", "HIGH", "V-" + vehicleId,
                    "车辆 " + e.get("plate") + " 实时速度 " + speed + " km/h，超过阈值 100 km/h");
        }
    }

    /** 4. 窗口聚合：10s 车辆指标窗口 / 60s 区域指标窗口（等价于 Flink Window）。 */
    class WindowAggJob implements EventBus.Handler {
        private final Map<Integer, long[]> vehicleAcc = new ConcurrentHashMap<>(); // id -> [cnt, speedSum, maxSpeed, overspeed]
        private final Map<Integer, long[]> regionAcc = new ConcurrentHashMap<>();  // regionId -> [cnt, speedSum]
        private long last10sFlush = System.currentTimeMillis();
        private long last60sFlush = System.currentTimeMillis();

        @Override
        public void handle(String topic, Map<String, Object> e) {
            int vehicleId = ((Number) e.get("vehicleId")).intValue();
            double speed = (Double) e.get("speedKmh");
            vehicleAcc.computeIfAbsent(vehicleId, k -> new long[4])[0]++;
            long[] a = vehicleAcc.get(vehicleId);
            a[1] += (long) (speed * 10);
            a[2] = Math.max(a[2], (long) (speed * 10));
            if (speed > 100) a[3]++;

            // 围栏区域统计借助 sim 侧维护的 regionId 太耦合，这里用经纬度落在哪个园区近似
            long now = System.currentTimeMillis();
            if (now - last10sFlush >= 10_000) {
                last10sFlush = now;
                flushVehicleWindow();
            }
            if (now - last60sFlush >= 60_000) {
                last60sFlush = now;
                flushRegionWindow();
            }
        }

        private void flushVehicleWindow() {
            if (vehicleAcc.isEmpty()) return;
            PipelineMetricsStore.WindowResult r = new PipelineMetricsStore.WindowResult(
                    windowId(10), "vehicle", System.currentTimeMillis());
            vehicleAcc.entrySet().stream()
                    .sorted((x, y) -> Long.compare(y.getValue()[1], x.getValue()[1]))
                    .limit(8)
                    .forEach(en -> {
                        long[] a = en.getValue();
                        double avg = a[0] == 0 ? 0 : a[1] / 10.0 / a[0];
                        r.rows.put("V-" + en.getKey(),
                                String.format("均值 %.1f km/h · 峰值 %.1f km/h · 超速 %d 次", avg, a[2] / 10.0, a[3]));
                    });
            vehicleAcc.clear();
            metrics.addWindowResult(r);
        }

        private void flushRegionWindow() {
            PipelineMetricsStore.WindowResult r = new PipelineMetricsStore.WindowResult(
                    windowId(60), "region", System.currentTimeMillis());
            r.rows.put("园区车流", "由区域维度汇总（模拟）");
            metrics.addWindowResult(r);
        }

        private String windowId(int sec) {
            LocalDateTime now = LocalDateTime.now().withNano(0);
            LocalDateTime start = now.minusSeconds(sec);
            return start.toLocalTime() + " ~ " + now.toLocalTime();
        }
    }

    /** 5. 订单状态流转：事件驱动更新宽表 + DWS 汇总（对应 Flink 订单状态机作业）。 */
    class OrderStateJob implements EventBus.Handler {
        @Override
        public void handle(String topic, Map<String, Object> e) {
            String action = (String) e.get("action");
            long orderId = ((Number) e.get("orderId")).longValue();
            int cargoId = ((Number) e.get("cargoId")).intValue();
            String status = (String) e.get("status");
            LocalDateTime ts = LocalDateTime.parse((String) e.get("ts"));
            String today = LocalDate.now().toString();

            switch (action) {
                case "ASSIGNED" -> {
                    int vehicleId = ((Number) e.get("vehicleId")).intValue();
                    int driverId = ((Number) e.get("driverId")).intValue();
                    double score = ((Number) e.get("score")).doubleValue();
                    int etaMin = ((Number) e.get("etaMin")).intValue();
                    jdbc.update("UPDATE ods_order_info SET status='待接单', vehicle_id=?, driver_id=?, dispatch_score=?, eta_min=? WHERE order_id=?",
                            vehicleId, driverId, score, etaMin, orderId);
                    jdbc.update("UPDATE dwd_order_info SET vehicle_id=?, driver_id=?, "
                                    + "plate_no=(SELECT plate_no FROM dim_vehicle WHERE vehicle_id=?), "
                                    + "driver_name=(SELECT driver_name FROM ods_driver_info WHERE driver_id=?), "
                                    + "dispatch_score=?, eta_min=? WHERE order_id=?",
                            vehicleId, driverId, vehicleId, driverId, score, etaMin, orderId);
                    jdbc.update("UPDATE dwd_driver_info SET status='出车中' WHERE driver_id=?", driverId);
                }
                case "ACCEPTED" -> {
                    jdbc.update("UPDATE ods_order_info SET status='已接单', accept_ts=? WHERE order_id=?", ts, orderId);
                    jdbc.update("UPDATE dwd_order_info SET status='已接单', accept_ts=? WHERE order_id=?", ts, orderId);
                }
                case "LOADING" -> {
                    jdbc.update("UPDATE ods_order_info SET status='装货中' WHERE order_id=?", orderId);
                    jdbc.update("UPDATE dwd_order_info SET status='装货中' WHERE order_id=?", orderId);
                }
                case "IN_TRANSIT" -> {
                    jdbc.update("UPDATE ods_order_info SET status='运输中' WHERE order_id=?", orderId);
                    jdbc.update("UPDATE dwd_order_info SET status='运输中' WHERE order_id=?", orderId);
                }
                case "DELIVERED" -> {
                    Integer vehicleId = (Integer) e.get("vehicleId");
                    Integer driverId = (Integer) e.get("driverId");
                    Integer regionId = (Integer) e.get("regionId");
                    long fulfillMin = ChronoUnit.MINUTES.between(
                            jdbc.queryForObject("SELECT create_ts FROM ods_order_info WHERE order_id=?", LocalDateTime.class, orderId), ts);
                    jdbc.update("UPDATE ods_order_info SET status='已送达', deliver_ts=? WHERE order_id=?", ts, orderId);
                    jdbc.update("UPDATE dwd_order_info SET status='已送达', deliver_ts=?, fulfill_min=? WHERE order_id=?",
                            ts, fulfillMin, orderId);
                    jdbc.update("UPDATE ods_cargo_info SET status='已完成' WHERE cargo_id=?", cargoId);
                    jdbc.update("UPDATE dwd_cargo_info SET status='已完成' WHERE cargo_id=?", cargoId);
                    jdbc.update("UPDATE dwd_driver_info SET status='在线' WHERE driver_id=?", driverId);
                    // DWS 订单日汇总（upsert）
                    jdbc.update("INSERT INTO dws_order_daily(dt, region_id, order_cnt, amount_sum, fulfilled_cnt, ontime_cnt, avg_dispatch_min) "
                                    + "SELECT ?, region_id, 1, amount, 1, CASE WHEN ? <= 120 THEN 1 ELSE 0 END, ? "
                                    + "FROM ods_order_info WHERE order_id=? "
                                    + "ON DUPLICATE KEY UPDATE order_cnt = order_cnt + 1, amount_sum = amount_sum + VALUES(amount_sum), "
                                    + "fulfilled_cnt = fulfilled_cnt + 1, ontime_cnt = ontime_cnt + VALUES(ontime_cnt)",
                            today, fulfillMin, fulfillMin, orderId);
                    // DWS 司机日汇总（upsert）
                    if (driverId != null) {
                        jdbc.update("INSERT INTO dws_driver_daily(dt, driver_id, order_cnt, active_min) VALUES (?,?,1,5) "
                                        + "ON DUPLICATE KEY UPDATE order_cnt = order_cnt + 1, active_min = active_min + 5",
                                today, driverId);
                    }
                    // DWS 车辆日汇总（upsert）
                    if (vehicleId != null) {
                        jdbc.update("INSERT INTO dws_vehicle_daily(dt, vehicle_id, order_cnt, online_min) VALUES (?,?,1,5) "
                                        + "ON DUPLICATE KEY UPDATE order_cnt = order_cnt + 1, online_min = online_min + 5",
                                today, vehicleId);
                    }
                }
                case "FAILED" -> {
                    jdbc.update("UPDATE ods_order_info SET status='调度失败' WHERE order_id=?", orderId);
                    jdbc.update("UPDATE dwd_order_info SET status='调度失败' WHERE order_id=?", orderId);
                    jdbc.update("UPDATE ods_cargo_info SET status='待调度' WHERE cargo_id=?", cargoId);
                    jdbc.update("UPDATE dwd_cargo_info SET status='待调度' WHERE cargo_id=?", cargoId);
                }
                default -> {
                }
            }
        }
    }

    /** 漂移/乱序统计（供 DQC 规则读取）。 */
    public double disorderRate() {
        return gpsCleanJob.disorderRate();
    }

    public long disorderCount() {
        return gpsCleanJob.disorderCount();
    }
}
