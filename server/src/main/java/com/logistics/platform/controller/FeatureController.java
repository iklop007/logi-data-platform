package com.logistics.platform.controller;

import com.logistics.platform.service.FeatureService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 特征工程与数据治理接口（面向算法团队协作）。 */
@RestController
@RequestMapping("/api")
public class FeatureController {

    private final FeatureService feature;

    public FeatureController(FeatureService feature) {
        this.feature = feature;
    }

    @GetMapping("/features/catalog")
    public Map<String, Object> catalog() {
        return feature.catalog();
    }

    @GetMapping("/features/samples")
    public Map<String, Object> samples(@RequestParam(defaultValue = "driver") String category) {
        return feature.samples(category);
    }

    @GetMapping("/governance/items")
    public List<Map<String, Object>> governanceItems() {
        return feature.governanceItems();
    }
}
