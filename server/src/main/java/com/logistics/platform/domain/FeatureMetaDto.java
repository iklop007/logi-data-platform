package com.logistics.platform.domain;

/** 特征库元数据（feature_meta，服务于算法团队特征工程）。 */
public record FeatureMetaDto(
        int featureId,
        String featureName,
        String category,
        String sourceTables,
        String computeJob,
        String updateFreq,
        double coverage,
        String dataType,
        String description) {
}
