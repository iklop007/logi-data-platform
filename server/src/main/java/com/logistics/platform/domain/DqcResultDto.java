package com.logistics.platform.domain;

import java.time.LocalDateTime;

/** 数据质量检查结果（dqc_result）。 */
public record DqcResultDto(
        long checkId,
        int ruleId,
        String ruleName,
        String targetTable,
        String status,
        double metricValue,
        double threshold,
        String alertMsg,
        LocalDateTime checkTs) {
}
