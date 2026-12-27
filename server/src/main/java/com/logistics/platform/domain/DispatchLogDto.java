package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 智能调度匹配日志（dispatch_log，记录打分特征明细）。 */
public record DispatchLogDto(
        long matchId,
        int cargoId,
        long orderId,
        int vehicleId,
        Integer driverId,
        double score,
        double distKm,
        int etaMin,
        double distScore,
        double loadScore,
        double driverScore,
        double etaScore,
        LocalDateTime ts) {
}
