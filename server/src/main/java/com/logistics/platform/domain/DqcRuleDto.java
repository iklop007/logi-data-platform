package com.logistics.platform.domain;

/** 数据质量规则（dqc_rule）。 */
public record DqcRuleDto(
        int ruleId,
        String ruleName,
        String targetTable,
        String ruleType,
        String expr,
        double threshold,
        String severity,
        int enabled,
        String description) {
}
