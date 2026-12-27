package com.logistics.platform.service;

import com.logistics.platform.sim.EventBus;
import com.logistics.platform.sim.RealtimeState;
import com.logistics.platform.util.GeoUtil;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 智能调度服务 —— 核心业务算法。
 *
 * 派单打分模型（多特征加权，特征血缘见 feature_meta 表 f_dispatch_score）：
 *   score = 0.30 × 距离分 + 0.25 × 载重匹配分 + 0.25 × 司机画像分 + 0.20 × ETA分
 *   - 距离分: 车辆当前距货源园区球面距离（Haversine），30km 参考衰减
 *   - 载重分: 额定载重需覆盖货重，且避免"大车拉小货"的资源浪费
 *   - 司机分: ads_driver_profile 综合评分（准点/安全/服务/效率/活跃）
 *   - ETA 分: 距离 ÷ 平均车速估算，90 分钟参考衰减
 * 打分明细写入 dispatch_log，供算法团队评估特征权重与模型迭代。
 */
@Service
public class DispatchService {

    private static final double W_DIST = 0.30, W_LOAD = 0.25, W_DRIVER = 0.25, W_ETA = 0.20;
    private static final double REF_DIST_KM = 30, REF_ETA_MIN = 90, AVG_SPEED = 55;

    private final JdbcTemplate jdbc;
    private final EventBus bus;
    private final RealtimeState state;
    private final AlertService alerts;
    private final OrderIdGenerator orderIds;
    private final AtomicInteger cargoSeq;

    public DispatchService(JdbcTemplate jdbc, EventBus bus, RealtimeState state,
                           AlertService alerts, OrderIdGenerator orderIds) {
        this.jdbc = jdbc;
        this.bus = bus;
        this.state = state;
        this.alerts = alerts;
        this.orderIds = orderIds;
        Integer maxCargo = jdbc.queryForObject("SELECT COALESCE(MAX(cargo_id), 0) FROM ods_cargo_info", Integer.class);
        this.cargoSeq = new AtomicInteger(Math.max(maxCargo == null ? 0 : maxCargo, 20000));
    }

    // ------------------------------------------------------------------ 货源接入

    /** 随机生成新货源并创建订单（模拟调度系统接入，由实时模拟器按节奏调用）。 */
    public synchronized long autoCreateOrder() {
        String[] types = {"普货", "冷链", "大件", "整车"};
        double[][] ranges = {{1, 5}, {3, 8}, {8, 20}, {15, 30}};
        double[] rates = {220, 350, 280, 200};
        double p = Math.random();
        int ti = p < 0.40 ? 0 : p < 0.60 ? 1 : p < 0.75 ? 2 : 3;

        int cargoId = cargoSeq.incrementAndGet();
        double weight = Math.round((ranges[ti][0] + Math.random() * (ranges[ti][1] - ranges[ti][0])) * 100) / 100.0;
        int regionId = 1 + (int) (Math.random() * 5);
        double amount = Math.round((weight * rates[ti] + 80 + Math.random() * 220) * 100) / 100.0;
        LocalDateTime now = LocalDateTime.now();

        jdbc.update("INSERT INTO ods_cargo_info(cargo_id, cargo_type, weight_t, region_id, origin, destination, amount, status, create_ts, deadline_ts) "
                        + "VALUES (?,?,?,?,?,?,?, '待调度', ?, ?)",
                cargoId, types[ti], weight, regionId, regionName(regionId), destName(), amount,
                now, now.plusHours(3 + (int) (Math.random() * 5)));
        jdbc.update("INSERT INTO dwd_cargo_info(cargo_id, cargo_type, weight_t, region_id, region_name, origin, destination, amount, status, create_ts, deadline_ts) "
                        + "VALUES (?,?,?,?,?,?,?,?, '待调度', ?, ?)",
                cargoId, types[ti], weight, regionId, regionName(regionId), regionName(regionId), destName(), amount,
                now, now.plusHours(3 + (int) (Math.random() * 5)));

        long orderId = orderIds.next();
        jdbc.update("INSERT INTO ods_order_info(order_id, cargo_id, region_id, cargo_type, weight_t, amount, status, create_ts) "
                        + "VALUES (?,?,?,?,?,?, '待接单', ?)",
                orderId, cargoId, regionId, types[ti], weight, amount, now);
        jdbc.update("INSERT INTO dwd_order_info(order_id, cargo_id, region_id, region_name, cargo_type, weight_t, amount, status, create_ts) "
                        + "VALUES (?,?,?,?,?,?,?, '待接单', ?)",
                orderId, cargoId, regionId, regionName(regionId), types[ti], weight, amount, now);

        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("action", "CREATED");
        evt.put("orderId", orderId);
        evt.put("cargoId", cargoId);
        evt.put("regionId", regionId);
        evt.put("ts", now.toString());
        bus.publish("ods.order.event", evt);
        return orderId;
    }

    // ------------------------------------------------------------------ 自动派单

    /** 为订单匹配最优空闲车辆；无可用运力返回 false（订单进入排队）。 */
    public boolean tryAutoAssign(long orderId) {
        Map<String, Object> order = jdbc.queryForMap(
                "SELECT cargo_id, region_id, weight_t FROM ods_order_info WHERE order_id=?", orderId);
        int cargoId = ((Number) order.get("cargo_id")).intValue();
        int regionId = ((Number) order.get("region_id")).intValue();
        double weight = ((Number) order.get("weight_t")).doubleValue();

        List<Map<String, Object>> candidates = matchCandidates(regionId, weight);
        if (candidates.isEmpty()) {
            return false;
        }
        Map<String, Object> best = candidates.get(0);
        assign(orderId, cargoId, regionId, weight, best);
        return true;
    }

    /** 订单排队超时 → 调度失败（触发时效性告警，货源回到待调度池）。 */
    public void failOrder(long orderId) {
        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("action", "FAILED");
        evt.put("orderId", orderId);
        evt.put("cargoId", jdbc.queryForObject("SELECT cargo_id FROM ods_order_info WHERE order_id=?", Integer.class, orderId));
        evt.put("status", "调度失败");
        evt.put("ts", LocalDateTime.now().toString());
        bus.publish("ods.order.event", evt);
        alerts.record("flink", "调度超时", "MEDIUM", "O-" + orderId,
                "订单 " + orderId + " 派单超时（运力不足），已转调度失败，货源回流待调度池");
    }

    // ------------------------------------------------------------------ 打分匹配

    /** 候选车辆打分（供自动派单与前端"智能调度"交互共用）。 */
    public List<Map<String, Object>> matchCandidates(int regionId, double weight) {
        Map<String, Object> region = jdbc.queryForMap(
                "SELECT center_lng, center_lat FROM dim_region WHERE region_id=?", regionId);
        double rLng = ((Number) region.get("center_lng")).doubleValue();
        double rLat = ((Number) region.get("center_lat")).doubleValue();

        List<Map<String, Object>> out = new ArrayList<>();
        for (RealtimeState.VehicleState v : state.all()) {
            if (!"空闲".equals(v.status)) {
                continue;
            }
            double capacity = jdbc.queryForObject(
                    "SELECT load_capacity_t FROM dim_vehicle WHERE vehicle_id=?", Double.class, v.vehicleId);
            if (capacity < weight) {
                continue; // 载重不满足，不可行解
            }
            Map<String, Object> dv = jdbc.queryForMap(
                    "SELECT driver_id FROM dim_vehicle WHERE vehicle_id=?", v.vehicleId);
            int driverId = ((Number) dv.get("driver_id")).intValue();

            double dist = GeoUtil.distanceKm(v.lat, v.lng, rLat, rLng);
            double distScore = Math.max(0, 1 - dist / REF_DIST_KM);
            double loadScore = Math.max(0.5, 1 - weight / capacity * 0.5);
            double driverScore = driverProfileScore(driverId);
            int etaMin = (int) Math.ceil(dist / AVG_SPEED * 60);
            double etaScore = Math.max(0, 1 - etaMin / REF_ETA_MIN);
            double score = W_DIST * distScore + W_LOAD * loadScore + W_DRIVER * driverScore + W_ETA * etaScore;

            Map<String, Object> c = new LinkedHashMap<>();
            c.put("vehicleId", v.vehicleId);
            c.put("plateNo", v.plateNo);
            c.put("driverId", driverId);
            c.put("driverName", driverName(driverId));
            c.put("driverLevel", driverLevel(driverId));
            c.put("capacityT", capacity);
            c.put("distKm", Math.round(dist * 100) / 100.0);
            c.put("etaMin", etaMin);
            c.put("distScore", round4(distScore));
            c.put("loadScore", round4(loadScore));
            c.put("driverScore", round4(driverScore));
            c.put("etaScore", round4(etaScore));
            c.put("score", round4(score));
            out.add(c);
        }
        out.sort(Comparator.comparingDouble((Map<String, Object> m) -> (double) m.get("score")).reversed());
        return out;
    }

    /** 落派单结果：更新订单 + 写打分明细（dispatch_log）+ 发布 ASSIGNED 事件。 */
    private void assign(long orderId, int cargoId, int regionId, double weight, Map<String, Object> best) {
        int vehicleId = (int) best.get("vehicleId");
        int driverId = (int) best.get("driverId");
        double score = (double) best.get("score");
        int etaMin = (int) best.get("etaMin");

        jdbc.update("UPDATE ods_cargo_info SET status='已调度' WHERE cargo_id=?", cargoId);
        jdbc.update("UPDATE dwd_cargo_info SET status='已调度' WHERE cargo_id=?", cargoId);

        jdbc.update("INSERT INTO dispatch_log(cargo_id, order_id, vehicle_id, driver_id, score, dist_km, eta_min, "
                        + "dist_score, load_score, driver_score, eta_score, ts) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                cargoId, orderId, vehicleId, driverId, score, best.get("distKm"), etaMin,
                best.get("distScore"), best.get("loadScore"), best.get("driverScore"), best.get("etaScore"),
                LocalDateTime.now());

        Map<String, Object> evt = new LinkedHashMap<>();
        evt.put("action", "ASSIGNED");
        evt.put("orderId", orderId);
        evt.put("cargoId", cargoId);
        evt.put("regionId", regionId);
        evt.put("vehicleId", vehicleId);
        evt.put("driverId", driverId);
        evt.put("score", score);
        evt.put("etaMin", etaMin);
        evt.put("ts", LocalDateTime.now().toString());
        bus.publish("ods.order.event", evt);
    }

    // ------------------------------------------------------------------ 前端手动派单

    /** 手动调度：预览候选打分。 */
    public Map<String, Object> preview(int cargoId) {
        Map<String, Object> cargo = jdbc.queryForMap(
                "SELECT region_id, weight_t FROM ods_cargo_info WHERE cargo_id=?", cargoId);
        int regionId = ((Number) cargo.get("region_id")).intValue();
        double weight = ((Number) cargo.get("weight_t")).doubleValue();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("cargoId", cargoId);
        out.put("candidates", matchCandidates(regionId, weight));
        out.put("weights", Map.of("dist", W_DIST, "load", W_LOAD, "driver", W_DRIVER, "eta", W_ETA));
        return out;
    }

    /** 手动调度：按选定车辆执行派单。 */
    public Map<String, Object> execute(int cargoId, int vehicleId) {
        Map<String, Object> cargo = jdbc.queryForMap(
                "SELECT region_id, weight_t, cargo_type, amount FROM ods_cargo_info WHERE cargo_id=?", cargoId);
        int regionId = ((Number) cargo.get("region_id")).intValue();
        double weight = ((Number) cargo.get("weight_t")).doubleValue();
        String type = (String) cargo.get("cargo_type");
        double amount = ((Number) cargo.get("amount")).doubleValue();

        long orderId = orderIds.next();
        LocalDateTime now = LocalDateTime.now();
        jdbc.update("INSERT INTO ods_order_info(order_id, cargo_id, region_id, cargo_type, weight_t, amount, status, create_ts) "
                        + "VALUES (?,?,?,?,?,?, '待接单', ?)",
                orderId, cargoId, regionId, type, weight, amount, now);
        jdbc.update("INSERT INTO dwd_order_info(order_id, cargo_id, region_id, region_name, cargo_type, weight_t, amount, status, create_ts) "
                        + "VALUES (?,?,?,?,?,?,?, '待接单', ?)",
                orderId, cargoId, regionId, regionName(regionId), type, weight, amount, now);

        List<Map<String, Object>> candidates = matchCandidates(regionId, weight);
        Map<String, Object> best = candidates.stream()
                .filter(c -> (int) c.get("vehicleId") == vehicleId)
                .findFirst()
                .orElse(candidates.isEmpty() ? null : candidates.get(0));
        if (best == null) {
            throw new IllegalStateException("该车辆当前不可用（不在空闲状态或载重不满足）");
        }
        assign(orderId, cargoId, regionId, weight, best);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("orderId", orderId);
        out.put("cargoId", cargoId);
        out.put("vehicleId", vehicleId);
        out.put("match", best);
        return out;
    }

    // ------------------------------------------------------------------ 工具

    /** 司机画像分：优先取画像宽表；画像任务未产出时回退货主评分（冷启动兼容）。 */
    private double driverProfileScore(int driverId) {
        try {
            Double s = jdbc.queryForObject(
                    "SELECT score FROM ads_driver_profile WHERE driver_id=?", Double.class, driverId);
            if (s != null) {
                return s / 100.0;
            }
        } catch (org.springframework.dao.EmptyResultDataAccessException ignored) {
            // 画像宽表尚未产出，走回退
        }
        Double rating = jdbc.queryForObject(
                "SELECT rating FROM ods_driver_info WHERE driver_id=?", Double.class, driverId);
        return rating == null ? 0.6 : rating / 5.0;
    }

    private String driverName(int driverId) {
        return jdbc.queryForObject("SELECT driver_name FROM ods_driver_info WHERE driver_id=?", String.class, driverId);
    }

    private String driverLevel(int driverId) {
        return jdbc.queryForObject(
                "SELECT l.level_name FROM ods_driver_info d JOIN dim_driver_level l ON d.level_id=l.level_id WHERE d.driver_id=?",
                String.class, driverId);
    }

    private double round4(double v) {
        return Math.round(v * 10000) / 10000.0;
    }

    private String regionName(int regionId) {
        return switch (regionId) {
            case 1 -> "城东物流园";
            case 2 -> "城西货场";
            case 3 -> "城南工业园";
            case 4 -> "城北综合园";
            default -> "高铁货运枢纽";
        };
    }

    private String destName() {
        String[] dests = {"临港新区", "高新区", "经济开发区", "港口物流区", "老城区", "新城区", "保税区", "工业园"};
        return dests[(int) (Math.random() * dests.length)];
    }
}
