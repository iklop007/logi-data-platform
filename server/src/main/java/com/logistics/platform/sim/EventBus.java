package com.logistics.platform.sim;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 事件总线 —— 演示环境中的 Kafka 等价物。
 * 生产环境由 Kafka(分区有序 + 消费组) 承担，topic 命名保持一致：
 *   ods.vehicle.gps   车辆 GPS 轨迹流
 *   ods.order.event   订单状态流
 *   ods.geofence.event 电子围栏进出事件流
 *   alert.event       告警事件流
 * 消费端（StreamJobs 中的各作业）以订阅方式消费，等价于 Flink DataStream 作业。
 */
@Component
public class EventBus {

    @FunctionalInterface
    public interface Handler {
        void handle(String topic, Map<String, Object> event);
    }

    /** topic -> 订阅者列表（等价于 Kafka 消费组内并行算子）。 */
    private final Map<String, List<Handler>> subscribers = new ConcurrentHashMap<>();
    /** topic -> 事件累计计数（供速率统计）。 */
    private final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();

    public void subscribe(String topic, Handler handler) {
        subscribers.computeIfAbsent(topic, k -> new CopyOnWriteArrayList<>()).add(handler);
    }

    /** 发布事件：同步分发给该 topic 的所有订阅者（演示环境单机即达）。 */
    public void publish(String topic, Map<String, Object> event) {
        counters.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
        List<Handler> handlers = subscribers.get(topic);
        if (handlers != null) {
            for (Handler h : handlers) {
                h.handle(topic, event);
            }
        }
    }

    public long total(String topic) {
        AtomicLong c = counters.get(topic);
        return c == null ? 0 : c.get();
    }

    public List<String> topics() {
        return List.copyOf(counters.keySet());
    }
}
