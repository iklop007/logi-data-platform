package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 订单明细（dwd_order_info 宽表）。 */
public record OrderDto(
        long orderId,
        int cargoId,
        int regionId,
        String regionName,
        String cargoType,
        double weightT,
        double amount,
        String status,
        LocalDateTime createTs,
        LocalDateTime acceptTs,
        LocalDateTime deliverTs,
        Integer vehicleId,
        String plateNo,
        Integer driverId,
        String driverName,
        Double dispatchScore,
        Integer etaMin,
        Integer fulfillMin) {
}
