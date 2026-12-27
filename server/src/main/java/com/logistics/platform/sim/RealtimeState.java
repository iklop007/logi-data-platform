package com.logistics.platform.sim;

import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 实时车辆状态存储（内存态，等价于 Flink 状态后端 / Redis 实时缓存）。
 * 供 GPS 模拟器写入、REST 接口即时读取，避免高频查询打库。
 */
@Component
public class RealtimeState {

    /** 单车实时状态。 */
    public static class VehicleState {
        public volatile int vehicleId;
        public volatile String plateNo;
        public volatile String status;       // 空闲/装货中/运输中/休息/离线
        public volatile double lng, lat;
        public volatile double speedKmh;
        public volatile double direction;
        public volatile String geohash;
        public volatile LocalDateTime ts = LocalDateTime.now();
        /** 当日累计里程/订单（实时累计，定期同步到 dws_vehicle_daily）。 */
        public volatile double todayMileageKm;
        public volatile int todayOrders;
        public volatile int overspeedCnt;
        /** 当前所在围栏区域（用于围栏进出检测）。 */
        public volatile Integer regionId;
        /** 关联进行中的订单（装货/运输中）。 */
        public volatile Long orderId;
    }

    private final ConcurrentHashMap<Integer, VehicleState> states = new ConcurrentHashMap<>();

    public void put(VehicleState s) {
        states.put(s.vehicleId, s);
    }

    public VehicleState get(int vehicleId) {
        return states.get(vehicleId);
    }

    public List<VehicleState> all() {
        return List.copyOf(states.values());
    }
}
