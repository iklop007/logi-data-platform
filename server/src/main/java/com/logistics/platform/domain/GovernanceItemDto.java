package com.logistics.platform.domain;

/** 数据治理事项（governance_item）。 */
public record GovernanceItemDto(
        int itemId,
        String itemName,
        String category,
        String status,
        int progress,
        String owner,
        String detail) {
}
