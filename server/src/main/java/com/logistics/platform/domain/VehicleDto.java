package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 车辆信息（dim_vehicle + 实时状态）。 */
public record VehicleDto(
        int vehicleId,
        String plateNo,
        int typeId,
        String typeName,
        double loadCapacityT,
        String status,
        Integer driverId,
        String driverName,
        int regionId,
        String regionName,
        double totalMileageKm,
        Double lng,
        Double lat,
        Double speedKmh,
        Double direction,
        String geohash,
        LocalDateTime lastGpsTime,
        int todayOrders,
        double todayMileageKm) {
}
