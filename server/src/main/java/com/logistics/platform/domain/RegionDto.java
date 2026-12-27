package com.logistics.platform.domain;

/** 区域/电子围栏（dim_region）。 */
public record RegionDto(
        int regionId,
        String regionName,
        double centerLng,
        double centerLat,
        double radiusKm) {
}
