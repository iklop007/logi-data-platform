package com.logistics.platform.sim;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 实时链路指标中心 —— 等价于 Flink Metrics + Kafka Lag 监控聚合。
 * 记录各 topic 的逐秒速率历史、算子吞吐/延迟/反压、窗口聚合结果，
 * 供"实时链路"页展示链路健康度。
 */
@Component
public class PipelineMetricsStore {

    /** 单个 topic 的运行指标。 */
    public static class TopicMetric {
        public final String topic;
        public final String name;
        public final List<Long> rateHistory = new ArrayList<>();   // 逐秒速率，保留 300 点
        public volatile long lastRate;
        public volatile long lastTotal;    // EventBus 累计计数（计算速率增量）
        public volatile long lag;          // 模拟消费位点滞后
        public long maxLag = 1000;

        TopicMetric(String topic, String name, long lag) {
            this.topic = topic;
            this.name = name;
            this.lag = lag;
        }
    }

    /** Flink 算子指标。 */
    public static class OperatorMetric {
        public final String name;
        public final String sourceTopic;
        public final int parallelism;
        public volatile long recordsInRate;
        public volatile long recordsOutRate;
        public volatile double latencyMs;
        public volatile double backpressure;
        public volatile String status = "RUNNING";
        public volatile long watermarkLagMs;

        OperatorMetric(String name, String sourceTopic, int parallelism) {
            this.name = name;
            this.sourceTopic = sourceTopic;
            this.parallelism = parallelism;
        }
    }

    /** 窗口聚合结果（10s 窗口，等价于 Flink Window 输出）。 */
    public static class WindowResult {
        public final String windowId;      // 例如 "10:30:20~10:30:30"
        public final String aggType;       // vehicle / region
        public final Map<String, String> rows = new LinkedHashMap<>();
        public final long ts;

        WindowResult(String windowId, String aggType, long ts) {
            this.windowId = windowId;
            this.aggType = aggType;
            this.ts = ts;
        }
    }

    private final Map<String, TopicMetric> topics = new LinkedHashMap<>();
    private final List<OperatorMetric> operators = new ArrayList<>();
    private final List<WindowResult> windowResults = new ArrayList<>(); // 最近 12 个窗口
    private final EventBus bus;
    private volatile long watermarkMs;

    public PipelineMetricsStore(EventBus bus) {
        this.bus = bus;
        registerTopic("ods.vehicle.gps", "车辆GPS轨迹流", 0);
        registerTopic("ods.order.event", "订单状态流", 0);
        registerTopic("ods.geofence.event", "电子围栏事件流", 0);
        registerTopic("alert.event", "告警事件流", 0);

        operators.add(new OperatorMetric("KafkaSource-GPS采集", "ods.vehicle.gps", 3));
        operators.add(new OperatorMetric("轨迹清洗+漂移检测", "ods.vehicle.gps", 4));
        operators.add(new OperatorMetric("超速告警", "ods.vehicle.gps", 2));
        operators.add(new OperatorMetric("电子围栏检测", "ods.vehicle.gps", 2));
        operators.add(new OperatorMetric("订单状态流转", "ods.order.event", 2));
        operators.add(new OperatorMetric("10s窗口聚合-车辆指标", "ods.vehicle.gps", 2));
        operators.add(new OperatorMetric("60s窗口聚合-区域指标", "ods.vehicle.gps", 2));
    }

    private void registerTopic(String topic, String name, long lag) {
        topics.put(topic, new TopicMetric(topic, name, lag));
    }

    public TopicMetric topic(String t) {
        return topics.get(t);
    }

    public Map<String, TopicMetric> topics() {
        return topics;
    }

    public List<OperatorMetric> operators() {
        return operators;
    }

    /** 采样器每秒调用：滑动速率历史 + 随机游走 lag/反压（模拟真实波动）。 */
    public synchronized void sample(double rnd) {
        for (TopicMetric m : topics.values()) {
            long total = bus.total(m.topic);   // EventBus 累计计数，采样差分得到速率
            m.lastRate = total - m.lastTotal;
            m.lastTotal = total;
            m.rateHistory.add(m.lastRate);
            if (m.rateHistory.size() > 300) m.rateHistory.remove(0);
            // lag 随机游走：GPS 流偶尔出现消费滞后（体现监控价值）
            if (m.lag > 0 && rnd < 0.15) m.lag = Math.max(0, m.lag - (long) (m.lag * 0.3));
            if (rnd > 0.985) m.lag = (long) (100 + rnd * 700);
            m.lag = Math.min(m.lag, m.maxLag);
        }
        watermarkMs = System.currentTimeMillis() - topics.get("ods.vehicle.gps").lag;
        for (OperatorMetric op : operators) {
            op.recordsInRate = topic(op.sourceTopic).lastRate;
            op.recordsOutRate = (long) (op.recordsInRate * (0.92 + rnd * 0.07));
            op.latencyMs = Math.round((3 + rnd * 25) * 10) / 10.0;
            op.backpressure = Math.round((rnd * 18) * 10) / 10.0;
            op.watermarkLagMs = Math.max(0, 800 + (long) (rnd * 4000));
        }
    }

    public synchronized void addWindowResult(WindowResult r) {
        windowResults.add(r);
        if (windowResults.size() > 12) windowResults.remove(0);
    }

    public List<WindowResult> windowResults() {
        return List.copyOf(windowResults);
    }

    public long watermarkMs() {
        return watermarkMs;
    }
}
