package com.logistics.platform.controller;

import com.logistics.platform.service.DispatchService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 智能调度接口（候选打分预览 + 手动派单 + 派单记录）。 */
@RestController
@RequestMapping("/api/dispatch")
public class DispatchController {

    private final DispatchService dispatch;
    private final JdbcTemplate jdbc;

    public DispatchController(DispatchService dispatch, JdbcTemplate jdbc) {
        this.dispatch = dispatch;
        this.jdbc = jdbc;
    }

    /** 候选车辆打分明细预览（不落库，供前端展示特征分解）。 */
    @PostMapping("/preview/{cargoId}")
    public Map<String, Object> preview(@PathVariable int cargoId) {
        return dispatch.preview(cargoId);
    }

    /** 执行派单：选定车辆后创建订单并完成匹配落库。 */
    @PostMapping("/execute/{cargoId}/{vehicleId}")
    public Map<String, Object> execute(@PathVariable int cargoId, @PathVariable int vehicleId) {
        return dispatch.execute(cargoId, vehicleId);
    }

    /** 近期派单记录（含打分明细，供算法效果复盘）。 */
    @GetMapping("/recent")
    public List<Map<String, Object>> recent() {
        return jdbc.queryForList(
                "SELECT l.match_id, l.cargo_id, l.order_id, l.vehicle_id, "
                        + "l.driver_id, v.plate_no, d.driver_name, l.score, "
                        + "l.dist_km, l.eta_min, l.dist_score, l.load_score, "
                        + "l.driver_score, l.eta_score, l.ts "
                        + "FROM dispatch_log l "
                        + "LEFT JOIN dim_vehicle v ON l.vehicle_id=v.vehicle_id "
                        + "LEFT JOIN ods_driver_info d ON l.driver_id=d.driver_id "
                        + "ORDER BY l.match_id DESC LIMIT 30");
    }
}
