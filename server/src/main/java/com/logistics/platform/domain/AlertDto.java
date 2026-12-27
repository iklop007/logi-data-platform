package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 实时告警事件（alert_event）。 */
public record AlertDto(
        long alertId,
        String source,
        String alertType,
        String level,
        String refId,
        String message,
        LocalDateTime ts,
        String status) {
}
