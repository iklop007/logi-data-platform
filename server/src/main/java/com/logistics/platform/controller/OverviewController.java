package com.logistics.platform.controller;

import com.logistics.platform.service.OverviewService;
import com.logistics.platform.service.WarehouseService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 数据总览大屏接口。 */
@RestController
@RequestMapping("/api/overview")
public class OverviewController {

    private final OverviewService overview;
    private final WarehouseService warehouse;

    public OverviewController(OverviewService overview, WarehouseService warehouse) {
        this.overview = overview;
        this.warehouse = warehouse;
    }

    @GetMapping("/kpi")
    public Map<String, Object> kpi() {
        return overview.kpi();
    }

    @GetMapping("/order-trend")
    public List<Map<String, Object>> orderTrend() {
        return overview.orderTrend();
    }

    @GetMapping("/order-status")
    public List<Map<String, Object>> orderStatus() {
        return overview.orderStatus();
    }

    @GetMapping("/region-hot")
    public List<Map<String, Object>> regionHot() {
        return overview.regionHot();
    }

    @GetMapping("/vehicle-types")
    public List<Map<String, Object>> vehicleTypes() {
        return overview.vehicleTypes();
    }

    @GetMapping("/fleet-status")
    public List<Map<String, Object>> fleetStatus() {
        return overview.fleetStatus();
    }

    @GetMapping("/alerts")
    public List<Map<String, Object>> alerts(@RequestParam(defaultValue = "10") int limit) {
        return overview.alerts(limit);
    }

    @GetMapping("/layer-stats")
    public Map<String, Object> layerStats() {
        return warehouse.layerStats();
    }
}
