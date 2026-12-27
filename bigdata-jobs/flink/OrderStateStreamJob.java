package com.logistics.flink;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * 订单状态实时流转作业（Flink）
 *
 * 职责：
 *   1. 订单状态机校验（待接单→已接单→装货中→运输中→已送达，非法跳转告警）；
 *   2. 履约时效计算（create → deliver 分钟数）；
 *   3. 60 秒事件时间窗口聚合区域订单指标（支撑调度大屏秒级刷新）。
 *
 * 上游：Kafka(ods.order.event)，下游：Hive/StarRocks（UPSERT）+ 调度大屏推送
 */
public class OrderStateStreamJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60_000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("ods.order.event")
                .setGroupId("flink-order-state")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<JSONObject> events = env
                .fromSource(source, org.apache.flink.api.common.eventtime.WatermarkStrategy
                        .<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((line, ts) ->
                                JSONObject.parseObject(line).getLongValue("eventTime")),
                        "order-source")
                .map((MapFunction<String, JSONObject>) JSONObject::parseObject)
                .name("parse-json");

        // 1. 状态机校验 + 时效计算
        events.keyBy(e -> e.getLong("orderId"))
                .process(new OrderStateFunction())
                .name("order-state-machine");

        // 2. 60s 窗口区域订单指标
        events.keyBy(e -> e.getInteger("regionId"))
                .window(TumblingEventTimeWindows.of(Time.seconds(60)))
                .process(new RegionOrderWindow())
                .name("region-order-window");

        env.execute("OrderStateStreamJob");
    }

    /** 订单状态机：非法跳转拦截 + 履约时长。 */
    static class OrderStateFunction extends KeyedProcessFunction<Long, JSONObject, String> {
        private transient ValueState<String> currentStatus;

        @Override
        public void open(Configuration parameters) {
            currentStatus = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("status", String.class));
        }

        @Override
        public void processElement(JSONObject e, Context ctx, Collector<String> out) throws Exception {
            String from = currentStatus.value();
            String to = e.getString("status");
            if (from == null) {
                // 首条事件：待接单 或 CREATED
                currentStatus.update(to);
                out.collect(e.toJSONString());
                return;
            }
            // 合法跳转表（其余跳转视为脏事件，记入数据质量告警）
            boolean legal = switch (to) {
                case "已接单" -> "待接单".equals(from);
                case "装货中" -> "已接单".equals(from);
                case "运输中" -> "装货中".equals(from);
                case "已送达" -> "运输中".equals(from);
                case "调度失败" -> "待接单".equals(from);
                default -> false;
            };
            if (!legal) {
                // 非法状态跳转：输出告警流（数据治理用）
                JSONObject alert = new JSONObject();
                alert.put("type", "ILLEGAL_STATUS_TRANSITION");
                alert.put("orderId", e.getLong("orderId"));
                alert.put("from", from);
                alert.put("to", to);
                out.collect(alert.toJSONString());
                return;
            }
            currentStatus.update(to);
            if ("已送达".equals(to)) {
                long fulfillMin = (e.getLongValue("eventTime") - e.getLongValue("createTs")) / 60_000;
                e.put("fulfillMin", fulfillMin);
                e.put("ontime", fulfillMin <= 120 ? 1 : 0);   // 准时口径：120 分钟内履约
            }
            out.collect(e.toJSONString());
        }
    }

    /** 60s 区域订单窗口：订单量/货值/履约量（大屏秒级刷新）。 */
    static class RegionOrderWindow extends ProcessWindowFunction<JSONObject, String, Integer, TimeWindow> {
        @Override
        public void process(Integer regionId, Context ctx, Iterable<JSONObject> events, Collector<String> out) {
            long orderCnt = 0, fulfilled = 0;
            double amount = 0;
            for (JSONObject e : events) {
                orderCnt++;
                if ("已送达".equals(e.getString("status"))) {
                    fulfilled++;
                }
                amount += e.getDoubleValue("amount");
            }
            JSONObject agg = new JSONObject();
            agg.put("windowStart", ctx.window().getStart());
            agg.put("windowEnd", ctx.window().getEnd());
            agg.put("regionId", regionId);
            agg.put("orderCnt", orderCnt);
            agg.put("fulfilled", fulfilled);
            agg.put("amount", amount);
            out.collect(agg.toJSONString());
        }
    }
}
