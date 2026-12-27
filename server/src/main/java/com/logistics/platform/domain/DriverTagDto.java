package com.logistics.platform.domain;

/** 司机标签（driver_tag）。 */
public record DriverTagDto(
        int driverId,
        String tagName,
        String tagValue,
        String tagType,
        double weight) {
}
