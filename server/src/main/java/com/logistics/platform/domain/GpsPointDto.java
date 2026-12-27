package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 轨迹点（dwd_vehicle_gps 清洗明细）。 */
public record GpsPointDto(
        long gpsId,
        int vehicleId,
        double lng,
        double lat,
        double speedKmh,
        double direction,
        String geohash,
        LocalDateTime gpsTime,
        int isDrift,
        int isValid) {
}
