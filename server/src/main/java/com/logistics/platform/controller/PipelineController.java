package com.logistics.platform.controller;

import com.logistics.platform.sim.PipelineMetricsStore;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 实时链路监控接口（等价于 Flink Metrics + Kafka Lag 监控）。 */
@RestController
@RequestMapping("/api/pipeline")
public class PipelineController {

    private final PipelineMetricsStore store;

    public PipelineController(PipelineMetricsStore store) {
        this.store = store;
    }

    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        Map<String, Object> out = new LinkedHashMap<>();
        List<Map<String, Object>> topics = new ArrayList<>();
        long totalRate = 0;
        for (PipelineMetricsStore.TopicMetric t : store.topics().values()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("topic", t.topic);
            m.put("name", t.name);
            m.put("rate", t.lastRate);
            m.put("lag", t.lag);
            m.put("history", new ArrayList<>(t.rateHistory));
            topics.add(m);
            totalRate += t.lastRate;
        }
        List<Map<String, Object>> operators = new ArrayList<>();
        for (PipelineMetricsStore.OperatorMetric op : store.operators()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("name", op.name);
            m.put("sourceTopic", op.sourceTopic);
            m.put("parallelism", op.parallelism);
            m.put("recordsInRate", op.recordsInRate);
            m.put("recordsOutRate", op.recordsOutRate);
            m.put("latencyMs", op.latencyMs);
            m.put("backpressure", op.backpressure);
            m.put("status", op.status);
            m.put("watermarkLagMs", op.watermarkLagMs);
            operators.add(m);
        }
        out.put("topics", topics);
        out.put("operators", operators);
        out.put("totalRate", totalRate);
        out.put("watermark", DateTimeFormatter.ofPattern("HH:mm:ss")
                .format(Instant.ofEpochMilli(store.watermarkMs()).atZone(ZoneId.systemDefault())));
        return out;
    }

    @GetMapping("/windows")
    public List<PipelineMetricsStore.WindowResult> windows() {
        return store.windowResults();
    }
}
