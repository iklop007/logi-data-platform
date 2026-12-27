package com.logistics.platform.sim;

import com.logistics.platform.service.AlertService;
import com.logistics.platform.service.DispatchService;
import com.logistics.platform.util.GeoHash;
import com.logistics.platform.util.GeoUtil;
import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.DependsOn;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 实时模拟引擎：调度业务数据源（等价于车机 GPS 上报 + 调度业务系统埋点）。
 *
 * 每秒一个 tick（演示环境时间加速 TIME_SCALE 倍），驱动：
 *   1. 30 台车辆的 GPS 轨迹上报（沿虚拟城市路网行驶，注入漂移点/乱序等脏数据供清洗作业演示）；
 *   2. 订单状态机流转（待接单→已接单→装货中→运输中→已送达/调度失败）；
 *   3. 货源接入与派单重试（运力紧张时订单排队，超时进入调度失败，触发 DQC SLA 告警）；
 *   4. 电子围栏进出检测（车辆驶入/驶离物流园区）。
 * 生产环境对应：Kafka Connector 采集 + 车联网网关上报 + 调度系统 CDC。
 */
@Component
@DependsOn("dataSeeder")
public class RealtimeSimulator {

    /** 演示时间加速倍率（让跨区运输在分钟级可见）。 */
    private static final double TIME_SCALE = 6.0;
    /** 预热 tick 数（约 10 分钟模拟时长），快速生成历史轨迹与订单流转。 */
    private static final int WARMUP_TICKS = 600;
    /** 运力不足时，待接单订单的排队超时（秒）。 */
    private static final int QUEUE_TIMEOUT_SEC = 60;

    private final JdbcTemplate jdbc;
    private final EventBus bus;
    private final RealtimeState state;
    private final PipelineMetricsStore metrics;
    private final DispatchService dispatch;
    private final AlertService alerts;

    private final Random rnd = new Random(20261227);
    private final Map<Integer, SimVehicle> vehicles = new LinkedHashMap<>();
    private final Map<Long, SimOrder> orders = new ConcurrentHashMap<>();
    /** 排队等待派单的订单：orderId -> 创建时间。 */
    private final Map<Long, LocalDateTime> waitingOrders = new ConcurrentHashMap<>();
    private final Map<Integer, RegionGeo> regions = new LinkedHashMap<>();

    private boolean warmup = true;
    private int tickCount = 0;
    private int burstTicksLeft = 0;
    /** 围栏告警冷却（秒/车），避免车辆在园区边界反复进出造成告警风暴。 */
    private final Map<Integer, Long> fenceAlertCool = new ConcurrentHashMap<>();
    private static final int FENCE_ALERT_COOLDOWN_SEC = 120;

    // ------------------------------------------------------------------ 内部模型

    static class RegionGeo {
        int id;
        String name;
        double lng, lat, radiusKm;
    }

    static class SimVehicle {
        int id;
        String plate;
        String status = "空闲";            // 空闲/装货中/运输中/休息/离线
        double lng, lat, speedKmh, direction;
        List<double[]> route = new ArrayList<>();
        int routeIdx;
        Integer regionId;
        Long orderId;
        double todayMileageKm;
        int todayOrders;
        int overspeedCnt;
        int overspeedTicks;
        LocalDateTime restUntil;
        boolean offline;
    }

    static class SimOrder {
        long orderId;
        int cargoId;
        int regionId;
        double[] regionCenter;
        double[] destination;
        Integer vehicleId;
        Integer driverId;
        String status = "待接单";
        LocalDateTime createTs;
        LocalDateTime confirmBy;      // 待接单 → 已接单
        LocalDateTime loadingDoneBy;  // 已接单 → 装货中
        LocalDateTime transportDoneBy;// 装货中 → 运输中
        LocalDateTime deliverTs;      // 运输中 → 已送达
    }

    public RealtimeSimulator(JdbcTemplate jdbc, EventBus bus, RealtimeState state,
                             PipelineMetricsStore metrics, DispatchService dispatch, AlertService alerts) {
        this.jdbc = jdbc;
        this.bus = bus;
        this.state = state;
        this.metrics = metrics;
        this.dispatch = dispatch;
        this.alerts = alerts;
    }

    // ------------------------------------------------------------------ 初始化

    @PostConstruct
    void init() {
        loadRegions();
        loadVehicles();
        adoptActiveOrders();
        subscribeEvents();
        // 预热：快速填充历史轨迹、完成一批订单，让驾驶舱打开即有数据
        for (int i = 0; i < WARMUP_TICKS; i++) {
            tick();
        }
        warmup = false;
        // 预热结束后立即补充 3 笔在途订单，保证页面打开即有实时业务流动
        for (int i = 0; i < 3; i++) {
            dispatch.autoCreateOrder();
        }
    }

    private void loadRegions() {
        jdbc.query("SELECT region_id, region_name, center_lng, center_lat, radius_km FROM dim_region",
                rs -> {
                    RegionGeo r = new RegionGeo();
                    r.id = rs.getInt(1);
                    r.name = rs.getString(2);
                    r.lng = rs.getDouble(3);
                    r.lat = rs.getDouble(4);
                    r.radiusKm = rs.getDouble(5);
                    regions.put(r.id, r);
                });
    }

    private void loadVehicles() {
        jdbc.query("SELECT vehicle_id, plate_no, status FROM dim_vehicle ORDER BY vehicle_id",
                rs -> {
                    SimVehicle v = new SimVehicle();
                    v.id = rs.getInt(1);
                    v.plate = rs.getString(2);
                    v.status = rs.getString(3);
                    v.offline = "离线".equals(v.status);
                    if ("休息".equals(v.status)) {
                        v.restUntil = LocalDateTime.now().plusMinutes(2 + rnd.nextInt(4));
                    }
                    double[] p = GeoCity.randomIntersection(rnd);
                    v.lng = p[0];
                    v.lat = p[1];
                    v.route = GeoCity.randomRoute(rnd);
                    v.routeIdx = 1;
                    v.speedKmh = 40 + rnd.nextDouble() * 25;
                    vehicles.put(v.id, v);
                    updateState(v);
                });
    }

    /** 接管启动时已在途的订单（种子数据），进入状态机继续流转。 */
    private void adoptActiveOrders() {
        LocalDateTime now = LocalDateTime.now();
        jdbc.query("SELECT order_id, cargo_id, region_id, vehicle_id, driver_id, status FROM ods_order_info "
                        + "WHERE status IN ('待接单','已接单','装货中','运输中')",
                rs -> {
                    SimOrder o = new SimOrder();
                    o.orderId = rs.getLong(1);
                    o.cargoId = rs.getInt(2);
                    o.regionId = rs.getInt(3);
                    o.vehicleId = (Integer) rs.getObject(4);
                    o.driverId = (Integer) rs.getObject(5);
                    o.status = rs.getString(6);
                    o.createTs = now.minusMinutes(1 + rnd.nextInt(4));
                    RegionGeo rg = regions.get(o.regionId);
                    o.regionCenter = rg == null ? new double[]{120.3, 36.2} : new double[]{rg.lng, rg.lat};
                    o.destination = nearRegionDestination(rg);
                    switch (o.status) {
                        case "待接单" -> o.confirmBy = now.plusSeconds(4 + rnd.nextInt(6));
                        case "已接单" -> o.loadingDoneBy = now.plusSeconds(5 + rnd.nextInt(8));
                        case "装货中" -> o.transportDoneBy = now.plusSeconds(10 + rnd.nextInt(15));
                        case "运输中" -> o.deliverTs = now.plusSeconds(20 + rnd.nextInt(25));
                        default -> {
                        }
                    }
                    orders.put(o.orderId, o);
                    // 车辆状态与订单联动
                    SimVehicle v = o.vehicleId == null ? null : vehicles.get(o.vehicleId);
                    if (v != null && !v.offline) {
                        v.orderId = o.orderId;
                        if ("运输中".equals(o.status)) {
                            v.status = "运输中";
                            v.route = GeoCity.routeTo(new double[]{v.lng, v.lat}, o.destination);
                            v.routeIdx = 1;
                        } else if ("装货中".equals(o.status) || "已接单".equals(o.status)) {
                            v.status = "装货中";
                            v.route = GeoCity.routeTo(new double[]{v.lng, v.lat}, o.regionCenter);
                            v.routeIdx = 1;
                        }
                        updateState(v);
                    }
                });
    }

    private void subscribeEvents() {
        // 订单创建事件：进入状态机并尝试派单（等价于 Flink 订单接入作业）
        bus.subscribe("ods.order.event", (topic, e) -> {
            if (!"CREATED".equals(e.get("action"))) {
                return;
            }
            SimOrder o = new SimOrder();
            o.orderId = ((Number) e.get("orderId")).longValue();
            o.cargoId = ((Number) e.get("cargoId")).intValue();
            o.regionId = ((Number) e.get("regionId")).intValue();
            o.createTs = LocalDateTime.now();
            RegionGeo rg = regions.get(o.regionId);
            o.regionCenter = rg == null ? new double[]{120.3, 36.2} : new double[]{rg.lng, rg.lat};
            o.destination = nearRegionDestination(rg);
            orders.put(o.orderId, o);
            if (!dispatch.tryAutoAssign(o.orderId)) {
                waitingOrders.put(o.orderId, o.createTs);
            }
        });
        // 派单成功事件：登记车辆，司机确认后开始装货
        bus.subscribe("ods.order.event", (topic, e) -> {
            if (!"ASSIGNED".equals(e.get("action"))) {
                return;
            }
            SimOrder o = orders.get(((Number) e.get("orderId")).longValue());
            if (o == null) {
                return;
            }
            o.vehicleId = ((Number) e.get("vehicleId")).intValue();
            o.driverId = ((Number) e.get("driverId")).intValue();
            o.confirmBy = LocalDateTime.now().plusSeconds(6 + rnd.nextInt(7));
            waitingOrders.remove(o.orderId);
        });
    }

    private double[] nearRegionDestination(RegionGeo rg) {
        if (rg == null) {
            return GeoCity.randomIntersection(rnd);
        }
        double dLng = (rnd.nextDouble() - 0.5) * 0.14;   // 约 ±7km
        double dLat = (rnd.nextDouble() - 0.5) * 0.10;
        return new double[]{rg.lng + dLng, rg.lat + dLat};
    }

    // ------------------------------------------------------------------ 主循环

    /** 每秒一次：驱动订单状态机、车辆行驶与 GPS 上报、货源接入、派单重试。 */
    @Scheduled(fixedRate = 1000, initialDelay = 1200)
    public void tick() {
        tickCount++;
        processOrderMachine();
        moveAndEmitGps();
        if (!warmup) {
            maybeCreateCargo();
        }
        if (tickCount % 4 == 0) {
            retryWaitingOrders();
        }
        if (tickCount % 5 == 0) {
            syncVehicleDaily();
        }
        metrics.sample(rnd.nextDouble());
    }

    /** 订单状态机：按计划时间点推进状态，并驱动车辆行为联动。 */
    private void processOrderMachine() {
        LocalDateTime now = LocalDateTime.now();
        Iterator<SimOrder> it = orders.values().iterator();
        while (it.hasNext()) {
            SimOrder o = it.next();
            try {
                switch (o.status) {
                    case "待接单" -> {
                        if (o.vehicleId != null && o.confirmBy != null && now.isAfter(o.confirmBy)) {
                            o.status = "已接单";
                            o.loadingDoneBy = now.plusSeconds(10 + rnd.nextInt(11));
                            publishOrderEvent(o, "ACCEPTED");
                            SimVehicle v = vehicles.get(o.vehicleId);
                            if (v != null && !v.offline) {
                                v.orderId = o.orderId;
                                v.status = "装货中";
                                v.route = GeoCity.routeTo(new double[]{v.lng, v.lat}, o.regionCenter);
                                v.routeIdx = 1;
                                updateState(v);
                            }
                        }
                    }
                    case "已接单" -> {
                        if (now.isAfter(o.loadingDoneBy)) {
                            o.status = "装货中";
                            o.transportDoneBy = now.plusSeconds(14 + rnd.nextInt(12));
                            publishOrderEvent(o, "LOADING");
                        }
                    }
                    case "装货中" -> {
                        if (now.isAfter(o.transportDoneBy)) {
                            o.status = "运输中";
                            o.deliverTs = now.plusSeconds(45 + rnd.nextInt(46));
                            publishOrderEvent(o, "IN_TRANSIT");
                            SimVehicle v = o.vehicleId == null ? null : vehicles.get(o.vehicleId);
                            if (v != null && !v.offline) {
                                v.status = "运输中";
                                v.route = GeoCity.routeTo(new double[]{v.lng, v.lat}, o.destination);
                                v.routeIdx = 1;
                                updateState(v);
                            }
                        }
                    }
                    case "运输中" -> {
                        if (now.isAfter(o.deliverTs)) {
                            o.status = "已送达";
                            publishOrderEvent(o, "DELIVERED");
                            SimVehicle v = o.vehicleId == null ? null : vehicles.get(o.vehicleId);
                            if (v != null) {
                                v.orderId = null;
                                v.todayOrders++;
                                // 12% 概率收车休息（模拟司机轮休，制造运力波动）
                                if (rnd.nextDouble() < 0.12) {
                                    v.status = "休息";
                                    v.restUntil = now.plusMinutes(3 + rnd.nextInt(4));
                                } else {
                                    v.status = "空闲";
                                    v.route = GeoCity.randomRoute(rnd);
                                    v.routeIdx = 1;
                                }
                                updateState(v);
                            }
                            it.remove();
                        }
                    }
                    default -> {
                    }
                }
            } catch (Exception ex) {
                // 状态机单订单异常不影响整体
            }
        }
        wakeRestedVehicles(now);
    }

    private void wakeRestedVehicles(LocalDateTime now) {
        for (SimVehicle v : vehicles.values()) {
            if ("休息".equals(v.status) && v.restUntil != null && now.isAfter(v.restUntil)) {
                v.status = "空闲";
                v.route = GeoCity.randomRoute(rnd);
                v.routeIdx = 1;
                updateState(v);
            }
        }
    }

    /** 车辆行驶 + GPS 上报 + 异常注入 + 围栏检测。 */
    private void moveAndEmitGps() {
        LocalDateTime now = LocalDateTime.now();
        for (SimVehicle v : vehicles.values()) {
            if (v.offline) {
                continue;
            }
            if ("休息".equals(v.status)) {
                v.speedKmh = 0;
            } else if (v.overspeedTicks > 0) {
                // 超速突发（触发实时告警作业）
                v.speedKmh = Math.min(122, 106 + rnd.nextDouble() * 16);
                v.overspeedTicks--;
                v.overspeedCnt++;
            } else {
                double base = "空闲".equals(v.status) ? 45 + rnd.nextDouble() * 20 : 52 + rnd.nextDouble() * 20;
                v.speedKmh = Math.max(28, base + (rnd.nextDouble() - 0.5) * 8);
                if (rnd.nextDouble() < 0.006) {
                    v.overspeedTicks = 3 + rnd.nextInt(4);
                }
            }

            if (v.speedKmh > 0) {
                moveAlongRoute(v);
            }

            // 轨迹异常注入：1.2% 漂移点、1.5% 时间乱序（供轨迹清洗与 DQC 演示）
            double lng = v.lng, lat = v.lat;
            String rawFlag = "NORMAL";
            if (rnd.nextDouble() < 0.012) {
                lng += (rnd.nextDouble() - 0.5) * 0.08;
                lat += (rnd.nextDouble() - 0.5) * 0.08;
                rawFlag = "DRIFT";
            }
            LocalDateTime ts = now;
            if (rnd.nextDouble() < 0.015) {
                ts = now.minusSeconds(2 + rnd.nextInt(4));
            }

            // GPS 事件发布（预热期降采样，控制启动数据量）
            if (!warmup || tickCount % 3 == 0) {
                Map<String, Object> evt = new LinkedHashMap<>();
                evt.put("vehicleId", v.id);
                evt.put("plate", v.plate);
                evt.put("lng", Math.round(lng * 1000000) / 1000000.0);
                evt.put("lat", Math.round(lat * 1000000) / 1000000.0);
                evt.put("speedKmh", Math.round(v.speedKmh * 10) / 10.0);
                evt.put("direction", Math.round(v.direction * 10) / 10.0);
                evt.put("geohash", GeoHash.encode(lat, lng, 7));
                evt.put("rawFlag", rawFlag);
                evt.put("ts", ts.toString());
                bus.publish("ods.vehicle.gps", evt);
            }

            // 电子围栏进出检测（时空数据典型场景）
            if (v.speedKmh > 0) {
                checkGeofence(v, now);
            }

            v.lng = lng;
            v.lat = lat;
            v.speedKmh = Math.round(v.speedKmh * 10) / 10.0;
            updateState(v);
        }
    }

    /** 沿路网行驶（曼哈顿路径，路口转向）。 */
    private void moveAlongRoute(SimVehicle v) {
        if (v.route.isEmpty()) {
            v.route = GeoCity.randomRoute(rnd);
            v.routeIdx = 1;
        }
        double distKm = v.speedKmh * TIME_SCALE / 3600.0;
        double[] target = v.route.get(Math.min(v.routeIdx, v.route.size() - 1));
        double d = GeoCity.distKm(new double[]{v.lng, v.lat}, target);
        int guard = 0;
        while (d < 0.15 && guard++ < 8) {
            if (v.routeIdx < v.route.size() - 1) {
                v.routeIdx++;
                target = v.route.get(v.routeIdx);
                d = GeoCity.distKm(new double[]{v.lng, v.lat}, target);
            } else {
                v.route = GeoCity.randomRoute(rnd);
                v.routeIdx = 1;
                target = v.route.get(v.routeIdx);
                d = GeoCity.distKm(new double[]{v.lng, v.lat}, target);
            }
        }
        double brg = GeoUtil.bearing(v.lat, v.lng, target[1], target[0]);
        double[] np = GeoUtil.move(v.lat, v.lng, brg, Math.min(distKm, d));
        v.lng = np[1];
        v.lat = np[0];
        v.direction = brg;
        v.todayMileageKm += Math.min(distKm, d);
    }

    /** 围栏检测：进入/驶离物流园区时发事件与 INFO 告警。 */
    private void checkGeofence(SimVehicle v, LocalDateTime now) {
        Integer inRegion = null;
        for (RegionGeo r : regions.values()) {
            if (GeoUtil.distanceKm(v.lat, v.lng, r.lat, r.lng) <= r.radiusKm) {
                inRegion = r.id;
                break;
            }
        }
        if (inRegion != v.regionId) {
            RegionGeo enter = inRegion == null ? null : regions.get(inRegion);
            RegionGeo exit = v.regionId == null ? null : regions.get(v.regionId);
            Map<String, Object> evt = new LinkedHashMap<>();
            evt.put("vehicleId", v.id);
            evt.put("plate", v.plate);
            evt.put("ts", now.toString());
            if (enter != null) {
                evt.put("type", "ENTER");
                evt.put("regionId", enter.id);
                evt.put("regionName", enter.name);
                bus.publish("ods.geofence.event", evt);
                // 仅"驶入"产生 INFO 告警，且单车 120s 冷却（防边界抖动风暴）
                long nowSec = System.currentTimeMillis() / 1000;
                Long last = fenceAlertCool.get(v.id);
                if (last == null || nowSec - last > FENCE_ALERT_COOLDOWN_SEC) {
                    fenceAlertCool.put(v.id, nowSec);
                    alerts.record("flink", "围栏事件", "INFO", "V-" + v.id,
                            "车辆 " + v.plate + " 驶入 " + enter.name);
                }
            } else if (exit != null) {
                evt.put("type", "EXIT");
                evt.put("regionId", exit.id);
                evt.put("regionName", exit.name);
                bus.publish("ods.geofence.event", evt);
            }
            v.regionId = inRegion;
        }
    }

    /** 货源接入：随机生成新货源并创建订单（周期 + 高峰突发，制造运力波动）。 */
    private void maybeCreateCargo() {
        double p = 0.055;
        if (burstTicksLeft > 0) {
            p = 0.35;
            burstTicksLeft--;
        } else if (rnd.nextDouble() < 0.008) {
            // 高峰突发：一次性接入 5 单 + 持续 18 秒高发，考验调度与 DQC SLA 规则
            burstTicksLeft = 18;
            for (int i = 0; i < 5; i++) {
                dispatch.autoCreateOrder();
            }
            return;
        }
        if (rnd.nextDouble() < p) {
            dispatch.autoCreateOrder();
        }
    }

    /** 排队订单重试派单；超时未派单 → 调度失败（触发 DQC 时效性告警）。 */
    private void retryWaitingOrders() {
        LocalDateTime now = LocalDateTime.now();
        Iterator<Map.Entry<Long, LocalDateTime>> it = waitingOrders.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, LocalDateTime> en = it.next();
            long orderId = en.getKey();
            SimOrder o = orders.get(orderId);
            if (o == null || "已送达".equals(o.status)) {
                it.remove();
                continue;
            }
            if (now.isAfter(en.getValue().plusSeconds(QUEUE_TIMEOUT_SEC))) {
                it.remove();
                orders.remove(orderId);
                dispatch.failOrder(orderId);
                continue;
            }
            if (idleVehicleCount() < 2) {
                continue; // 运力不足，继续排队
            }
            if (dispatch.tryAutoAssign(orderId)) {
                it.remove();
            }
        }
    }

    private long idleVehicleCount() {
        return vehicles.values().stream()
                .filter(v -> !v.offline && "空闲".equals(v.status)).count();
    }

    private void publishOrderEvent(SimOrder o, String action) {
        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("action", action);
        evt.put("orderId", o.orderId);
        evt.put("cargoId", o.cargoId);
        evt.put("regionId", o.regionId);
        evt.put("vehicleId", o.vehicleId);
        evt.put("driverId", o.driverId);
        evt.put("status", o.status);
        evt.put("ts", LocalDateTime.now().toString());
        bus.publish("ods.order.event", evt);
    }

    /** 每 5 秒将实时里程/状态同步回数仓明细与汇总表。 */
    private void syncVehicleDaily() {
        String today = LocalDateTime.now().toLocalDate().toString();
        for (SimVehicle v : vehicles.values()) {
            if (v.offline) {
                continue;
            }
            jdbc.update("UPDATE dim_vehicle SET status = ?, total_mileage_km = total_mileage_km + ? WHERE vehicle_id = ?",
                    v.status, Math.round(v.todayMileageKm * 100) / 100.0, v.id);
            // 每 5 秒累计一次：里程增量折算平均速度（km/h = 里程 / 小时数）
            double deltaMileage = Math.round(v.todayMileageKm * 100) / 100.0;
            double avgSpeed = Math.round(v.todayMileageKm * 720 * 100) / 100.0;
            jdbc.update("INSERT INTO dws_vehicle_daily (dt, vehicle_id, mileage_km, online_min, order_cnt, avg_speed_kmh, overspeed_cnt) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?) "
                            + "ON DUPLICATE KEY UPDATE mileage_km = mileage_km + VALUES(mileage_km), "
                            + "online_min = online_min + VALUES(online_min), order_cnt = order_cnt + VALUES(order_cnt), "
                            + "overspeed_cnt = overspeed_cnt + VALUES(overspeed_cnt), "
                            + "avg_speed_kmh = CASE WHEN online_min + VALUES(online_min) > 0 THEN mileage_km * 60.0 / (online_min + VALUES(online_min)) ELSE 0 END",
                    today, v.id, deltaMileage, 5.0 / 60,
                    v.todayOrders, avgSpeed, v.overspeedCnt);
            v.todayMileageKm = 0;
            v.todayOrders = 0;
            v.overspeedCnt = 0;
        }
    }

    private void updateState(SimVehicle v) {
        RealtimeState.VehicleState s = new RealtimeState.VehicleState();
        s.vehicleId = v.id;
        s.plateNo = v.plate;
        s.status = v.status;
        s.lng = v.lng;
        s.lat = v.lat;
        s.speedKmh = v.speedKmh;
        s.direction = v.direction;
        s.geohash = GeoHash.encode(v.lat, v.lng, 7);
        s.ts = LocalDateTime.now();
        s.todayMileageKm = v.todayMileageKm;
        s.todayOrders = v.todayOrders;
        s.overspeedCnt = v.overspeedCnt;
        s.regionId = v.regionId;
        s.orderId = v.orderId;
        state.put(s);
    }
}
