package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 货源信息（ods_cargo_info）。 */
public record CargoDto(
        int cargoId,
        String cargoType,
        double weightT,
        int regionId,
        String regionName,
        String origin,
        String destination,
        double amount,
        String status,
        LocalDateTime createTs,
        LocalDateTime deadlineTs) {
}
