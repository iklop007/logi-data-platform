package com.logistics.platform.domain;

/** 司机信息 + 画像概览（dwd_driver_info + ads_driver_profile）。 */
public record DriverDto(
        int driverId,
        String driverName,
        String phone,
        int levelId,
        String levelName,
        int workYears,
        String specialty,
        double rating,
        String status,
        Double score,
        Double ontimeScore,
        Double safetyScore,
        Double serviceScore,
        Double efficiencyScore,
        Double activeScore,
        Double fatigueScore,
        int todayOrders,
        double todayMileageKm) {
}
