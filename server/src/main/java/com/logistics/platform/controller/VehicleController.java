package com.logistics.platform.controller;

import com.logistics.platform.domain.GpsPointDto;
import com.logistics.platform.sim.GeoCity;
import com.logistics.platform.sim.RealtimeState;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 车辆监控接口（实时位置/轨迹/统计 + 地图元数据）。 */
@RestController
@RequestMapping("/api")
public class VehicleController {

    private final JdbcTemplate jdbc;
    private final RealtimeState state;

    public VehicleController(JdbcTemplate jdbc, RealtimeState state) {
        this.jdbc = jdbc;
        this.state = state;
    }

    /** 车辆清单（维度 + 实时状态 + 今日指标）。 */
    @GetMapping("/vehicles")
    public List<Map<String, Object>> vehicles() {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT v.vehicle_id, v.plate_no, v.type_id, t.type_name, "
                        + "v.load_capacity_t, v.status dimStatus, v.driver_id, d.driver_name, "
                        + "v.region_id, r.region_name, v.total_mileage_km, "
                        + "COALESCE(s.mileage_km,0) today_mileage, COALESCE(s.order_cnt,0) today_orders, "
                        + "COALESCE(s.overspeed_cnt,0) overspeed_cnt "
                        + "FROM dim_vehicle v JOIN dim_vehicle_type t ON v.type_id=t.type_id "
                        + "LEFT JOIN dim_region r ON v.region_id=r.region_id "
                        + "LEFT JOIN ods_driver_info d ON v.driver_id=d.driver_id "
                        + "LEFT JOIN dws_vehicle_daily s ON s.vehicle_id=v.vehicle_id AND s.dt=CURRENT_DATE "
                        + "ORDER BY v.vehicle_id");
        for (Map<String, Object> row : rows) {
            RealtimeState.VehicleState vs = state.get(((Number) row.get("vehicle_id")).intValue());
            if (vs != null) {
                row.put("status", vs.status);
                row.put("lng", vs.lng);
                row.put("lat", vs.lat);
                row.put("speedKmh", vs.speedKmh);
                row.put("direction", vs.direction);
                row.put("geohash", vs.geohash);
                row.put("lastGpsTime", vs.ts.toString());
                row.put("todayMileage", ((Number) row.get("today_mileage")).doubleValue() + vs.todayMileageKm);
            } else {
                row.put("status", row.get("dimStatus"));
            }
        }
        return rows;
    }

    /** 实时位置流（前端 2 秒轮询，供地图渲染）。 */
    @GetMapping("/vehicles/realtime")
    public List<Map<String, Object>> realtime() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (RealtimeState.VehicleState v : state.all()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("vehicleId", v.vehicleId);
            m.put("plateNo", v.plateNo);
            m.put("status", v.status);
            m.put("lng", v.lng);
            m.put("lat", v.lat);
            m.put("speedKmh", v.speedKmh);
            m.put("direction", v.direction);
            m.put("geohash", v.geohash);
            m.put("regionId", v.regionId);
            m.put("orderId", v.orderId);
            m.put("ts", v.ts.toString());
            out.add(m);
        }
        return out;
    }

    /** 单车轨迹（近 30 分钟清洗明细，含漂移点标记）。 */
    @GetMapping("/vehicles/{id}/track")
    public List<GpsPointDto> track(@PathVariable int id) {
        List<GpsPointDto> rows = jdbc.query(
                "SELECT gps_id, vehicle_id, lng, lat, speed_kmh, direction, geohash, gps_time, is_drift, is_valid "
                        + "FROM dwd_vehicle_gps WHERE vehicle_id=? AND gps_time > DATEADD('MINUTE', -30, CURRENT_TIMESTAMP) "
                        + "ORDER BY gps_id DESC LIMIT 800",
                (rs, i) -> new GpsPointDto(rs.getLong(1), rs.getInt(2), rs.getDouble(3), rs.getDouble(4),
                        rs.getDouble(5), rs.getDouble(6), rs.getString(7),
                        rs.getTimestamp(8).toLocalDateTime(), rs.getInt(9), rs.getInt(10)),
                id);
        // 倒序返回，保证轨迹时序
        List<GpsPointDto> asc = new ArrayList<>(rows);
        java.util.Collections.reverse(asc);
        return asc;
    }

    /** 地图元数据：城市范围 + 路网 + 园区围栏（前端画布坐标系）。 */
    @GetMapping("/map/meta")
    public Map<String, Object> mapMeta() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("bounds", Map.of(
                "minLng", GeoCity.MIN_LNG, "maxLng", GeoCity.MAX_LNG,
                "minLat", GeoCity.MIN_LAT, "maxLat", GeoCity.MAX_LAT));
        out.put("roads", GeoCity.roadSegments());
        out.put("regions", jdbc.queryForList(
                "SELECT region_id, region_name, center_lng, center_lat, radius_km "
                        + "FROM dim_region ORDER BY region_id"));
        return out;
    }

    /** 单车统计（供车辆详情面板）。 */
    @GetMapping("/vehicles/{id}/stats")
    public Map<String, Object> stats(@PathVariable int id) {
        Map<String, Object> out = jdbc.queryForMap(
                "SELECT v.plate_no, v.status dimStatus, v.total_mileage_km, "
                        + "COALESCE(s.mileage_km,0) today_mileage, COALESCE(s.order_cnt,0) today_orders, "
                        + "COALESCE(s.avg_speed_kmh,0) avg_speed, COALESCE(s.overspeed_cnt,0) overspeed_cnt "
                        + "FROM dim_vehicle v LEFT JOIN dws_vehicle_daily s "
                        + "ON s.vehicle_id=v.vehicle_id AND s.dt=CURRENT_DATE WHERE v.vehicle_id=?", id);
        RealtimeState.VehicleState vs = state.get(id);
        if (vs != null) {
            out.put("status", vs.status);
            out.put("speedKmh", vs.speedKmh);
            out.put("geohash", vs.geohash);
            out.put("lng", vs.lng);
            out.put("lat", vs.lat);
            out.put("lastGpsTime", vs.ts.toString());
            out.put("liveMileage", Math.round(vs.todayMileageKm * 100) / 100.0);
        }
        out.put("queryTime", LocalDateTime.now().toString());
        return out;
    }
}
