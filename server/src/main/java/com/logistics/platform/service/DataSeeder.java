package com.logistics.platform.service;

import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;

/**
 * 演示数据初始化：维度、车辆/司机/货源主数据、近 7 日历史订单、
 * 分层汇总（DWS/ADS）、ETL 任务注册、DQC 规则、特征库元数据与治理事项。
 * 使用固定随机种子保证每次启动数据可复现。
 */
@Component
public class DataSeeder {

    private static final String[] SURNAMES = {"王", "李", "张", "刘", "陈", "杨", "黄", "赵", "吴", "周",
            "徐", "孙", "马", "朱", "胡", "郭", "何", "高", "林", "罗", "郑", "梁", "谢", "宋", "唐",
            "许", "韩", "冯", "邓", "曹"};
    private static final String[] GIVEN = {"伟", "强", "军", "勇", "斌", "超", "磊", "涛", "明", "刚",
            "平", "辉", "健", "华", "杰", "峰", "志强", "建国", "文博", "宇轩", "子豪", "浩然",
            "天佑", "梓睿", "俊杰", "志远", "家豪", "鹏飞", "立伟", "海峰"};
    private static final String[] SPECIALTIES = {"普货运输", "冷链专线", "大件运输", "长途干线"};
    private static final String[] CARGO_TYPES = {"普货", "冷链", "大件", "整车"};
    private static final double[] CARGO_TYPE_PROB = {0.40, 0.20, 0.15, 0.25};
    private static final double[][] CARGO_WEIGHT_RANGE = {{1, 5}, {3, 8}, {8, 20}, {15, 30}};
    private static final double[] CARGO_RATE = {220, 350, 280, 200};

    private final JdbcTemplate jdbc;
    private final Random rnd = new Random(20261227);

    public DataSeeder(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @PostConstruct
    void seed() {
        seedDims();
        seedDrivers();
        seedVehicles();
        seedCargos();
        seedHistoryOrders();
        seedDwsDwsAds();
        seedTodayAggregates();
        seedMetaTables();
    }

    // ------------------------------------------------------------------ 维度

    private void seedDims() {
        Object[][] regions = {
                {1, "城东物流园", 120.62, 36.30, 6.0},
                {2, "城西货场", 120.16, 36.16, 5.0},
                {3, "城南工业园", 120.34, 36.09, 5.0},
                {4, "城北综合园", 120.46, 36.40, 5.0},
                {5, "高铁货运枢纽", 120.28, 36.26, 4.0},
        };
        for (Object[] r : regions) {
            jdbc.update("INSERT INTO dim_region(region_id, region_name, center_lng, center_lat, radius_km) VALUES (?,?,?,?,?)",
                    r[0], r[1], r[2], r[3], r[4]);
        }
        Object[][] types = {
                {1, "厢式货车 4.2米", 2.0},
                {2, "高栏车 6.8米", 5.0},
                {3, "冷藏车 9.6米", 12.0},
                {4, "平板车 13米", 30.0},
        };
        for (Object[] t : types) {
            jdbc.update("INSERT INTO dim_vehicle_type(type_id, type_name, load_capacity_t) VALUES (?,?,?)",
                    t[0], t[1], t[2]);
        }
        Object[][] levels = {{1, "初级", 0}, {2, "熟练", 60}, {3, "资深", 80}, {4, "金牌", 90}};
        for (Object[] l : levels) {
            jdbc.update("INSERT INTO dim_driver_level(level_id, level_name, min_score) VALUES (?,?,?)",
                    l[0], l[1], l[2]);
        }
    }

    // ------------------------------------------------------------------ 司机

    private void seedDrivers() {
        Set<String> used = new HashSet<>();
        for (int i = 1; i <= 30; i++) {
            String name;
            do {
                name = SURNAMES[rnd.nextInt(SURNAMES.length)] + GIVEN[rnd.nextInt(GIVEN.length)];
            } while (!used.add(name));
            String phone = "138" + String.format("%08d", rnd.nextInt(100000000));
            int years = 1 + rnd.nextInt(12);
            String specialty = SPECIALTIES[rnd.nextInt(SPECIALTIES.length)];
            double rating = Math.round((4.3 + rnd.nextDouble() * 0.7) * 100) / 100.0;
            int levelId = rating >= 4.8 && years >= 5 ? 4 : rating >= 4.6 ? 3 : years >= 2 ? 2 : 1;
            String status = "在线";
            jdbc.update("INSERT INTO ods_driver_info(driver_id, driver_name, phone, level_id, work_years, specialty, rating, status) "
                            + "VALUES (?,?,?,?,?,?,?,?)",
                    i, name, phone, levelId, years, specialty, rating, status);
            jdbc.update("INSERT INTO dwd_driver_info(driver_id, driver_name, phone, level_id, level_name, work_years, specialty, rating, status) "
                            + "VALUES (?,?,?,?,?,?,?,?,?)",
                    i, name, phone, levelId, levelName(levelId), years, specialty, rating, status);
        }
    }

    private String levelName(int levelId) {
        return switch (levelId) {
            case 4 -> "金牌";
            case 3 -> "资深";
            case 2 -> "熟练";
            default -> "初级";
        };
    }

    // ------------------------------------------------------------------ 车辆

    private void seedVehicles() {
        int[] typeOf = new int[31];
        int idx = 1;
        for (int t = 1; t <= 4; t++) {
            int cnt = switch (t) {
                case 1 -> 8;
                case 2 -> 10;
                case 3 -> 7;
                default -> 5;
            };
            for (int k = 0; k < cnt && idx <= 30; k++) {
                typeOf[idx++] = t;
            }
        }
        for (int i = 1; i <= 30; i++) {
            String plate = "鲁B·" + (char) ('A' + rnd.nextInt(26)) + String.format("%04d", rnd.nextInt(10000));
            int typeId = typeOf[i];
            double capacity = switch (typeId) {
                case 1 -> 2.0;
                case 2 -> 5.0;
                case 3 -> 12.0;
                default -> 30.0;
            };
            // 5 台离线、3 台休息，其余空闲（制造运力波动，让调度算法有决策空间）
            String status = i <= 5 ? "离线" : (i <= 8 ? "休息" : "空闲");
            double mileage = 30000 + rnd.nextDouble() * 150000;
            jdbc.update("INSERT INTO dim_vehicle(vehicle_id, plate_no, type_id, load_capacity_t, status, driver_id, region_id, total_mileage_km) "
                            + "VALUES (?,?,?,?,?,?,?,?)",
                    i, plate, typeId, capacity, status, i, 1 + rnd.nextInt(5), Math.round(mileage * 100) / 100.0);
        }
        jdbc.update("UPDATE ods_driver_info SET status='休息' WHERE driver_id <= 8");
        jdbc.update("UPDATE dwd_driver_info SET status='休息' WHERE driver_id <= 8");
    }

    // ------------------------------------------------------------------ 货源

    private void seedCargos() {
        for (int i = 1; i <= 12; i++) {
            int cargoId = 1000 + i;
            int typeIdx = pickType();
            double weight = Math.round((CARGO_WEIGHT_RANGE[typeIdx][0]
                    + rnd.nextDouble() * (CARGO_WEIGHT_RANGE[typeIdx][1] - CARGO_WEIGHT_RANGE[typeIdx][0])) * 100) / 100.0;
            int regionId = 1 + rnd.nextInt(5);
            double amount = Math.round((weight * CARGO_RATE[typeIdx] + 80 + rnd.nextDouble() * 220) * 100) / 100.0;
            boolean pending = i <= 4;
            LocalDateTime createTs = pending
                    ? LocalDateTime.now().minusMinutes(10 + rnd.nextInt(50))
                    : LocalDateTime.now().minusDays(1 + rnd.nextInt(3));
            String status = pending ? "待调度" : "已完成";
            String origin = regionName(regionId);
            String destination = destName();
            insertCargo(cargoId, typeIdx, weight, regionId, origin, destination, amount, status, createTs, pending);
        }
    }

    private void insertCargo(int cargoId, int typeIdx, double weight, int regionId,
                             String origin, String destination, double amount,
                             String status, LocalDateTime createTs, boolean pending) {
        LocalDateTime deadline = pending ? LocalDateTime.now().plusHours(2 + rnd.nextInt(4)) : createTs.plusHours(4);
        jdbc.update("INSERT INTO ods_cargo_info(cargo_id, cargo_type, weight_t, region_id, origin, destination, amount, status, create_ts, deadline_ts) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?)",
                cargoId, CARGO_TYPES[typeIdx], weight, regionId, origin, destination, amount, status, createTs, deadline);
        jdbc.update("INSERT INTO dwd_cargo_info(cargo_id, cargo_type, weight_t, region_id, region_name, origin, destination, amount, status, create_ts, deadline_ts) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                cargoId, CARGO_TYPES[typeIdx], weight, regionId, regionName(regionId), origin, destination, amount, status, createTs, deadline);
    }

    // ------------------------------------------------------------------ 历史订单

    private void seedHistoryOrders() {
        LocalDate today = LocalDate.now();
        long orderId = 2026122000001L;
        // 近 7 日历史订单（D-7 ~ D-1）
        for (int offset = 7; offset >= 1; offset--) {
            LocalDate date = today.minusDays(offset);
            int base = 45 + (date.getDayOfWeek() == DayOfWeek.SATURDAY || date.getDayOfWeek() == DayOfWeek.SUNDAY ? 18 : 0);
            int cnt = base + rnd.nextInt(15);
            for (int k = 0; k < cnt; k++) {
                LocalDateTime createTs = date.atTime(pickHour(), rnd.nextInt(60), rnd.nextInt(60));
                boolean fulfilled = rnd.nextDouble() < 0.96;
                int acceptMin = 3 + rnd.nextInt(22);
                int fulfillMin = fulfilled ? 30 + rnd.nextInt(170) : 0;
                LocalDateTime acceptTs = fulfilled ? createTs.plusMinutes(acceptMin) : null;
                LocalDateTime deliverTs = fulfilled ? acceptTs.plusMinutes(fulfillMin) : null;
                insertOrder(orderId++, createTs, acceptTs, deliverTs, fulfilled, fulfillMin);
            }
        }
        // 今日上午已完成订单（D0 0:00~12:00）
        for (int k = 0; k < 25; k++) {
            LocalDateTime createTs = today.atTime(6 + rnd.nextInt(7), rnd.nextInt(60), rnd.nextInt(60));
            int acceptMin = 3 + rnd.nextInt(20);
            int fulfillMin = 35 + rnd.nextInt(150);
            insertOrder(orderId++, createTs, createTs.plusMinutes(acceptMin),
                    createTs.plusMinutes(acceptMin + fulfillMin), true, fulfillMin);
        }
        // 今日在途订单（待接单 x2 / 已接单 x2 / 装货中 x2 / 运输中 x2），由实时模拟器接管流转
        LocalDateTime now = LocalDateTime.now();
        int cargoId = 9001;
        for (int k = 0; k < 2; k++) {
            insertActiveOrder(orderId++, "待接单", now.minusMinutes(1 + rnd.nextInt(3)), cargoId++);
        }
        for (int k = 0; k < 2; k++) {
            insertActiveOrder(orderId++, "已接单", now.minusMinutes(4 + rnd.nextInt(4)), cargoId++);
        }
        for (int k = 0; k < 2; k++) {
            insertActiveOrder(orderId++, "装货中", now.minusMinutes(10 + rnd.nextInt(6)), cargoId++);
        }
        for (int k = 0; k < 2; k++) {
            insertActiveOrder(orderId++, "运输中", now.minusMinutes(20 + rnd.nextInt(15)), cargoId++);
        }
    }

    /** 在途订单：已绑定车辆司机，模拟器接管后续状态流转。 */
    private void insertActiveOrder(long orderId, String status, LocalDateTime createTs, int cargoId) {
        int typeIdx = pickType();
        double weight = randWeight(typeIdx);
        int regionId = 1 + rnd.nextInt(5);
        int vehicleId = 9 + rnd.nextInt(22);
        int driverId = vehicleId;
        double amount = Math.round((weight * CARGO_RATE[typeIdx] + 80 + rnd.nextDouble() * 200) * 100) / 100.0;
        LocalDateTime acceptTs = "待接单".equals(status) ? null : createTs.plusMinutes(4 + rnd.nextInt(8));
        insertCargo(cargoId, typeIdx, weight, regionId, regionName(regionId), destName(), amount, "已调度", createTs, false);
        jdbc.update("INSERT INTO ods_order_info(order_id, cargo_id, region_id, cargo_type, weight_t, amount, status, create_ts, accept_ts, deliver_ts, vehicle_id, driver_id, dispatch_score, eta_min) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                orderId, cargoId, regionId, CARGO_TYPES[typeIdx], weight, amount, status, createTs, acceptTs, null,
                vehicleId, driverId, Math.round((0.72 + rnd.nextDouble() * 0.2) * 10000) / 10000.0, 25 + rnd.nextInt(45));
        jdbc.update("INSERT INTO dwd_order_info(order_id, cargo_id, region_id, region_name, cargo_type, weight_t, amount, status, create_ts, accept_ts, deliver_ts, vehicle_id, plate_no, driver_id, driver_name, dispatch_score, eta_min, fulfill_min) "
                        + "SELECT o.order_id, o.cargo_id, o.region_id, r.region_name, o.cargo_type, o.weight_t, o.amount, o.status, o.create_ts, o.accept_ts, o.deliver_ts, o.vehicle_id, v.plate_no, o.driver_id, d.driver_name, o.dispatch_score, o.eta_min, NULL "
                        + "FROM ods_order_info o JOIN dim_region r ON o.region_id=r.region_id "
                        + "JOIN dim_vehicle v ON o.vehicle_id=v.vehicle_id "
                        + "JOIN ods_driver_info d ON o.driver_id=d.driver_id WHERE o.order_id=?",
                orderId);
    }

    private void insertOrder(long orderId, LocalDateTime createTs, LocalDateTime acceptTs,
                             LocalDateTime deliverTs, boolean fulfilled, int fulfillMin) {
        int typeIdx = pickType();
        double weight = randWeight(typeIdx);
        int regionId = 1 + rnd.nextInt(5);
        double amount = Math.round((weight * CARGO_RATE[typeIdx] + 80 + rnd.nextDouble() * 220) * 100) / 100.0;
        Integer vehicleId = fulfilled ? 1 + rnd.nextInt(30) : null;
        Integer driverId = vehicleId;
        // 订单与货源一一对应：履约失败订单的货源回到待调度池（可重新派单）
        int cargoId = 10000 + (int) (orderId - 2026122000001L);
        insertCargo(cargoId, typeIdx, weight, regionId, regionName(regionId), destName(), amount,
                fulfilled ? "已完成" : "待调度", createTs, false);
        jdbc.update("INSERT INTO ods_order_info(order_id, cargo_id, region_id, cargo_type, weight_t, amount, status, create_ts, accept_ts, deliver_ts, vehicle_id, driver_id, dispatch_score, eta_min) "
                        + "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                orderId, cargoId, regionId, CARGO_TYPES[typeIdx], weight, amount,
                fulfilled ? "已送达" : "调度失败", createTs, acceptTs, deliverTs, vehicleId, driverId,
                Math.round((0.7 + rnd.nextDouble() * 0.25) * 10000) / 10000.0, 20 + rnd.nextInt(50));
        jdbc.update("INSERT INTO dwd_order_info(order_id, cargo_id, region_id, region_name, cargo_type, weight_t, amount, status, create_ts, accept_ts, deliver_ts, vehicle_id, plate_no, driver_id, driver_name, dispatch_score, eta_min, fulfill_min) "
                        + "SELECT o.order_id, o.cargo_id, o.region_id, r.region_name, o.cargo_type, o.weight_t, o.amount, o.status, o.create_ts, o.accept_ts, o.deliver_ts, o.vehicle_id, v.plate_no, o.driver_id, d.driver_name, o.dispatch_score, o.eta_min, ? "
                        + "FROM ods_order_info o JOIN dim_region r ON o.region_id=r.region_id "
                        + "LEFT JOIN dim_vehicle v ON o.vehicle_id=v.vehicle_id "
                        + "LEFT JOIN ods_driver_info d ON o.driver_id=d.driver_id WHERE o.order_id=?",
                fulfillMin, orderId);
    }

    // ------------------------------------------------------------------ DWS/ADS 历史汇总

    private void seedDwsDwsAds() {
        LocalDate today = LocalDate.now();
        for (int offset = 7; offset >= 1; offset--) {
            LocalDate date = today.minusDays(offset);
            String dt = date.toString();
            // 订单日汇总（由历史订单聚合而来，模拟离线 T+1 产出）
            jdbc.update("INSERT INTO dws_order_daily(dt, region_id, order_cnt, amount_sum, fulfilled_cnt, ontime_cnt, avg_dispatch_min) "
                            + "SELECT ?, region_id, COUNT(*), COALESCE(SUM(amount),0), "
                            + "SUM(CASE WHEN status='已送达' THEN 1 ELSE 0 END), "
                            + "SUM(CASE WHEN status='已送达' AND TIMESTAMPDIFF(MINUTE, create_ts, deliver_ts) <= 120 THEN 1 ELSE 0 END), "
                            + "COALESCE(AVG(TIMESTAMPDIFF(MINUTE, create_ts, accept_ts)), 0) "
                            + "FROM dwd_order_info WHERE create_ts >= ? AND create_ts < ? GROUP BY region_id",
                    dt, date.atStartOfDay(), date.plusDays(1).atStartOfDay());
            // 货源日汇总
            for (int r = 1; r <= 5; r++) {
                for (int t = 0; t < 4; t++) {
                    int cnt = 8 + rnd.nextInt(22);
                    double avgW = (CARGO_WEIGHT_RANGE[t][0] + CARGO_WEIGHT_RANGE[t][1]) / 2;
                    jdbc.update("INSERT INTO dws_cargo_daily(dt, region_id, cargo_type, cargo_cnt, weight_sum) VALUES (?,?,?,?,?)",
                            dt, r, CARGO_TYPES[t], cnt, Math.round(cnt * avgW * 100) / 100.0);
                }
            }
            // 车辆/司机日指标
            for (int v = 1; v <= 30; v++) {
                if (v <= 5 && rnd.nextDouble() < 0.5) continue; // 离线车辆部分日期无运营
                int onlineMin = 300 + rnd.nextInt(420);
                double mileage = Math.round((120 + rnd.nextDouble() * 200) * 100) / 100.0;
                int orderCnt = 2 + rnd.nextInt(7);
                double avgSpeed = Math.round((42 + rnd.nextDouble() * 20) * 100) / 100.0;
                jdbc.update("INSERT INTO dws_vehicle_daily(dt, vehicle_id, mileage_km, online_min, order_cnt, avg_speed_kmh, overspeed_cnt) "
                                + "VALUES (?,?,?,?,?,?,?)",
                        dt, v, mileage, onlineMin, orderCnt, avgSpeed, rnd.nextInt(4));
                jdbc.update("INSERT INTO dws_driver_daily(dt, driver_id, order_cnt, ontime_rate, rating_avg, active_min, mileage_km, overspeed_cnt) "
                                + "VALUES (?,?,?,?,?,?,?,?)",
                        dt, v, orderCnt, Math.round((0.75 + rnd.nextDouble() * 0.25) * 10000) / 10000.0,
                        Math.round((4.3 + rnd.nextDouble() * 0.7) * 100) / 100.0, onlineMin, mileage, rnd.nextInt(4));
            }
            // ADS 应用层（T+1 产出）
            jdbc.update("INSERT INTO ads_fulfillment_rate(dt, region_id, order_cnt, fulfill_rate, ontime_rate, avg_dispatch_min) "
                            + "SELECT dt, region_id, order_cnt, fulfilled_cnt * 1.0 / order_cnt, ontime_cnt * 1.0 / fulfilled_cnt, avg_dispatch_min "
                            + "FROM dws_order_daily WHERE dt = ?", dt);
            for (int r = 1; r <= 5; r++) {
                jdbc.update("INSERT INTO ads_cargo_hot(dt, region_id, hot_score, cargo_cnt, weight_sum) "
                                + "SELECT dt, region_id, SUM(cargo_cnt * (weight_sum / cargo_cnt)), SUM(cargo_cnt), SUM(weight_sum) "
                                + "FROM dws_cargo_daily WHERE dt = ? AND region_id = ? GROUP BY dt, region_id", dt, r);
            }
            jdbc.update("INSERT INTO ads_dispatch_efficiency(dt, match_cnt, avg_match_ms, avg_eta_min, avg_score) VALUES (?,?,?,?,?)",
                    dt, 40 + rnd.nextInt(40), 8 + rnd.nextInt(18), 30 + rnd.nextInt(30),
                    Math.round((0.72 + rnd.nextDouble() * 0.16) * 10000) / 10000.0);
        }
    }

    /**
     * 今日 T+0 汇总播种：由今日上午已履约订单聚合出 DWS/ADS（模拟午间 mini-batch 已产出），
     * 后续实时链路增量 upsert 到同一批表，保证分层数据口径一致。
     */
    private void seedTodayAggregates() {
        String today = LocalDate.now().toString();
        LocalDateTime start = LocalDate.now().atStartOfDay();
        // DWS 订单日汇总（今日上午批次）
        jdbc.update("INSERT INTO dws_order_daily(dt, region_id, order_cnt, amount_sum, fulfilled_cnt, ontime_cnt, avg_dispatch_min) "
                        + "SELECT ?, region_id, COUNT(*), COALESCE(SUM(amount),0), "
                        + "SUM(CASE WHEN status='已送达' THEN 1 ELSE 0 END), "
                        + "SUM(CASE WHEN status='已送达' AND TIMESTAMPDIFF(MINUTE, create_ts, deliver_ts) <= 120 THEN 1 ELSE 0 END), "
                        + "COALESCE(AVG(TIMESTAMPDIFF(MINUTE, create_ts, accept_ts)), 0) "
                        + "FROM dwd_order_info WHERE create_ts >= ? GROUP BY region_id",
                today, start);
        // DWS 司机日汇总
        jdbc.update("INSERT INTO dws_driver_daily(dt, driver_id, order_cnt, ontime_rate, rating_avg, active_min, mileage_km, overspeed_cnt) "
                        + "SELECT ?, o.driver_id, COUNT(*), COALESCE(AVG(CASE WHEN fulfill_min <= 120 THEN 1.0 ELSE 0.0 END), 0.9), "
                        + "COALESCE(AVG(d.rating), 4.6), COUNT(*) * 60, COUNT(*) * 25, 0 "
                        + "FROM dwd_order_info o JOIN ods_driver_info d ON o.driver_id=d.driver_id "
                        + "WHERE o.create_ts >= ? AND o.status='已送达' GROUP BY o.driver_id",
                today, start);
        // DWS 车辆日汇总
        jdbc.update("INSERT INTO dws_vehicle_daily(dt, vehicle_id, mileage_km, online_min, order_cnt, avg_speed_kmh, overspeed_cnt) "
                        + "SELECT ?, vehicle_id, COUNT(*) * 30, COUNT(*) * 60, COUNT(*), 52, 0 "
                        + "FROM dwd_order_info WHERE create_ts >= ? AND status='已送达' AND vehicle_id IS NOT NULL GROUP BY vehicle_id",
                today, start);
        // DWS 货源日汇总（今日新接入货源）
        jdbc.update("INSERT INTO dws_cargo_daily(dt, region_id, cargo_type, cargo_cnt, weight_sum) "
                        + "SELECT ?, region_id, cargo_type, COUNT(*), SUM(weight_t) "
                        + "FROM dwd_cargo_info WHERE create_ts >= ? GROUP BY region_id, cargo_type",
                today, start);
        // ADS 履约率 / 货源热度（今日快照）
        jdbc.update("INSERT INTO ads_fulfillment_rate(dt, region_id, order_cnt, fulfill_rate, ontime_rate, avg_dispatch_min) "
                        + "SELECT dt, region_id, order_cnt, fulfilled_cnt * 1.0 / order_cnt, "
                        + "ontime_cnt * 1.0 / NULLIF(fulfilled_cnt,0), avg_dispatch_min "
                        + "FROM dws_order_daily WHERE dt=?",
                today);
        jdbc.update("INSERT INTO ads_cargo_hot(dt, region_id, hot_score, cargo_cnt, weight_sum) "
                        + "SELECT dt, region_id, SUM(cargo_cnt * (weight_sum / NULLIF(cargo_cnt,0))), SUM(cargo_cnt), SUM(weight_sum) "
                        + "FROM dws_cargo_daily WHERE dt=? GROUP BY dt, region_id",
                today);
        jdbc.update("INSERT INTO ads_dispatch_efficiency(dt, match_cnt, avg_match_ms, avg_eta_min, avg_score) VALUES (?,?,?,?,?)",
                today, 25, 12, 40, 0.81);
    }

    // ------------------------------------------------------------------ 元数据

    private void seedMetaTables() {
        Object[][] tasks = {
                {1, "ods_vehicle_gps 实时采集", "ODS", "Flink CDC", "*/5 * * * * ?", 220},
                {2, "ods_order_event 实时采集", "ODS", "Flink CDC", "*/5 * * * * ?", 300},
                {3, "dwd_vehicle_gps 轨迹清洗", "DWD", "Flink", "*/5 * * * * ?", 380},
                {4, "dwd_order_info 订单清洗关联", "DWD", "Spark SQL", "0 */1 * * * ?", 8200},
                {5, "dwd_cargo_info 货源标准化", "DWD", "Spark SQL", "0 */1 * * * ?", 4600},
                {6, "dws_order_daily 订单日汇总", "DWS", "Spark SQL", "0 2 * * * ?", 15600},
                {7, "dws_vehicle_daily 车辆日指标", "DWS", "Spark SQL", "0 3 * * * ?", 12300},
                {8, "dws_driver_daily 司机日指标", "DWS", "Spark SQL", "0 3 * * * ?", 13100},
                {9, "dws_cargo_daily 货源日汇总", "DWS", "Hive SQL", "0 3 * * * ?", 9200},
                {10, "ads_fulfillment_rate 履约率看板", "ADS", "Hive SQL", "0 4 * * * ?", 6100},
                {11, "ads_driver_profile 司机画像宽表", "ADS", "Spark (Scala)", "0 4 * * * ?", 20500},
                {12, "ads_vehicle_utilization 车辆利用率", "ADS", "Hive SQL", "0 4 * * * ?", 7300},
                {13, "ads_cargo_hot 货源热度", "ADS", "Hive SQL", "0 4 * * * ?", 5200},
                {14, "dim_region 维表同步", "DIM", "DataX", "0 1 * * * ?", 3200},
                {15, "司机特征回填(特征工程)", "特征", "Spark (Scala)", "0 5 * * * ?", 18200},
                {16, "数据质量 DQC 巡检", "质量", "Python", "*/5 * * * * ?", 4300},
        };
        for (Object[] t : tasks) {
            jdbc.update("INSERT INTO etl_task(task_id, task_name, layer, engine, schedule_cron, status, last_duration_ms, avg_duration_ms, rows_affected, retry_cnt, last_msg) "
                            + "VALUES (?,?,?,?,?, 'SUCCESS', ?, ?, ?, 0, '任务执行成功')",
                    t[0], t[1], t[2], t[3], t[4], t[5], t[5], 5000 + rnd.nextInt(20000));
        }

        Object[][] rules = {
                {1, "订单主键唯一性", "ods_order_info", "唯一性", "COUNT(*) = COUNT(DISTINCT order_id)", 0, "HIGH", "主键重复数"},
                {2, "订单宽表空值率", "dwd_order_info", "完整性", "plate_no / driver_name 空值占比", 0.02, "MEDIUM", "已接单订单车牌/司机名空值率"},
                {3, "GPS 速度异常率", "ods_vehicle_gps", "准确性", "speed < 0 或 > 150 的占比", 0.01, "HIGH", "速度超出物理合理范围"},
                {4, "轨迹漂移点占比", "dwd_vehicle_gps", "准确性", "is_drift = 1 的占比", 0.05, "MEDIUM", "GPS 定位漂移点比例"},
                {5, "轨迹时间乱序率", "dwd_vehicle_gps", "一致性", "gps_time 倒序事件占比", 0.05, "MEDIUM", "乱序事件由水位线容忍，占比过高需排查时钟"},
                {6, "订单金额合理性", "dwd_order_info", "准确性", "amount 超出 [0, 50000] 的记录数", 0, "HIGH", "金额越界记录数"},
                {7, "订单状态合法性", "dwd_order_info", "一致性", "status 不在枚举值内的记录数", 0, "MEDIUM", "非法状态记录数"},
                {8, "调度时效 SLA", "dwd_order_info", "时效性", "待接单超过 60 秒的订单数", 0, "HIGH", "运力紧张时订单排队超时触发"},
                {9, "冷链履约时效", "dwd_order_info", "时效性", "冷链订单履约超过 240 分钟的数量", 0, "MEDIUM", "冷链时效管控"},
                {10, "轨迹采集量水位", "ods_vehicle_gps", "完整性", "近 5 分钟采集条数下限", 60, "HIGH", "低于水位说明采集链路异常"},
        };
        for (Object[] r : rules) {
            jdbc.update("INSERT INTO dqc_rule(rule_id, rule_name, target_table, rule_type, expr, threshold, severity, enabled, description) "
                            + "VALUES (?,?,?,?,?,?,?,1,?)",
                    r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7]);
        }

        Object[][] feats = {
                {1, "司机准点率(近7日)", "司机", "dws_driver_daily", "spark_driver_profile", "每日", 0.98, "DOUBLE", "准时送达订单占比"},
                {2, "司机安全评分", "司机", "dws_driver_daily+轨迹", "spark_driver_profile", "每日", 0.98, "DOUBLE", "超速/急加速等折算"},
                {3, "司机服务评分", "司机", "dws_driver_daily", "spark_driver_profile", "每日", 0.98, "DOUBLE", "货主评分加权"},
                {4, "司机近7日在线时长", "司机", "dws_driver_daily", "spark_driver_profile", "每日", 0.98, "DOUBLE", "接单活跃度"},
                {5, "司机疲劳度", "司机", "dws_driver_daily", "spark_driver_profile", "每日", 0.95, "DOUBLE", "连续在线时长折算，疲劳预警用"},
                {6, "车辆近7日里程", "车辆", "dws_vehicle_daily", "spark_vehicle_feature", "每日", 0.99, "DOUBLE", "运营强度"},
                {7, "车辆利用率", "车辆", "dws_vehicle_daily", "spark_vehicle_feature", "每日", 0.99, "DOUBLE", "在线时长占比"},
                {8, "车辆超速次数", "车辆", "dws_vehicle_daily", "spark_vehicle_feature", "每日", 0.99, "INT", "安全风险特征"},
                {9, "区域货源热度", "时空", "dws_cargo_daily", "hive_cargo_hot", "每日", 0.97, "DOUBLE", "货量×频次加权"},
                {10, "货源区域GeoHash", "时空", "dim_region", "flink_geofence", "实时", 0.92, "STRING", "空间索引，轨迹邻近查询"},
                {11, "订单ETA预估", "交叉", "dwd_order_info+轨迹", "flink_eta", "实时", 0.90, "DOUBLE", "基于实时车速与距离"},
                {12, "派单匹配打分", "交叉", "dispatch_log+画像", "spark_dispatch_score", "实时", 0.95, "DOUBLE", "距离/载重/司机/ETA 加权"},
                {13, "时段特征(高峰标记)", "时空", "dwd_order_info", "spark_time_feature", "每日", 1.00, "INT", "早晚高峰/平峰标记"},
                {14, "司机区域偏好", "交叉", "dws_driver_daily", "spark_driver_profile", "每日", 0.93, "STRING", "高频服务区域"},
        };
        for (Object[] f : feats) {
            jdbc.update("INSERT INTO feature_meta(feature_id, feature_name, category, source_tables, compute_job, update_freq, coverage, data_type, description) "
                            + "VALUES (?,?,?,?,?,?,?,?,?)",
                    f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7], f[8]);
        }

        Object[][] gov = {
                {1, "慢SQL治理：订单宽表关联查询优化（分区裁剪+谓词下推）", "查询优化", "已完成", 100, "数仓组", "平均耗时从 42s 降至 3.1s"},
                {2, "冷数据生命周期：90天前轨迹数据转存对象存储", "存储治理", "治理中", 70, "平台组", "预计释放 HDFS 32TB"},
                {3, "重复模型治理：下线 3 个重复 DWS 中间表", "模型治理", "已完成", 100, "数仓组", "统一出口 dws_order_daily"},
                {4, "元数据补齐：DWD 层字段注释覆盖率 100%", "元数据", "治理中", 85, "数仓组", "接入数据地图自动采集"},
                {5, "小文件合并：Spark 任务 coalesce 调优", "存储治理", "已完成", 100, "平台组", "HDFS 小文件数下降 76%"},
                {6, "血缘梳理：订单主题域全链路血缘", "元数据", "已完成", 100, "数仓组", "ODS→DWD→DWS→ADS 全链路打通"},
        };
        for (Object[] g : gov) {
            jdbc.update("INSERT INTO governance_item(item_id, item_name, category, status, progress, owner, detail) VALUES (?,?,?,?,?,?,?)",
                    g[0], g[1], g[2], g[3], g[4], g[5], g[6]);
        }
    }

    // ------------------------------------------------------------------ 工具方法

    private int pickType() {
        double p = rnd.nextDouble();
        double acc = 0;
        for (int i = 0; i < CARGO_TYPE_PROB.length; i++) {
            acc += CARGO_TYPE_PROB[i];
            if (p <= acc) return i;
        }
        return 0;
    }

    private double randWeight(int typeIdx) {
        double[] range = CARGO_WEIGHT_RANGE[typeIdx];
        return Math.round((range[0] + rnd.nextDouble() * (range[1] - range[0])) * 100) / 100.0;
    }

    /** 按业务峰谷加权的小时分布（早高峰/午后/晚高峰）。 */
    private int pickHour() {
        int[] hours = {0, 1, 2, 3, 4, 5, 6, 7, 8, 8, 9, 9, 9, 10, 10, 11,
                12, 13, 14, 14, 15, 15, 16, 16, 17, 18, 19, 19, 20, 20, 21, 22, 23};
        return hours[rnd.nextInt(hours.length)];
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
        return dests[rnd.nextInt(dests.length)];
    }
}
