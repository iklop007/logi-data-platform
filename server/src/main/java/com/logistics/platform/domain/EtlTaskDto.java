package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** ETL 任务状态（etl_task，生产由 Airflow/DolphinScheduler 调度）。 */
public record EtlTaskDto(
        int taskId,
        String taskName,
        String layer,
        String engine,
        String scheduleCron,
        String status,
        LocalDateTime lastStartTs,
        LocalDateTime lastEndTs,
        long lastDurationMs,
        long avgDurationMs,
        long rowsAffected,
        int retryCnt,
        String lastMsg) {
}
