package com.logistics.flink;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.util.Collector;
import com.alibaba.fastjson.JSONObject;

import java.time.Duration;
import java.util.Properties;

/**
 * 车辆 GPS 轨迹实时清洗作业（Flink DataStream API，生产实时链路）
 *
 * 链路：Kafka(ods.vehicle.gps) → 轨迹清洗(本作业) → Kafka(dwd.vehicle.gps.clean) → HDFS/Hive
 * 处理逻辑（与离线 Spark 清洗口径对齐）：
 *   1. 事件时间 + 5s 水位线容忍乱序；
 *   2. KeyedState 保存单车前序点，Haversine 位移 > 0.6km 判漂移（打标，不物理丢弃）；
 *   3. 速度合法性校验（0~150 km/h）；
 *   4. 超速事件旁路输出告警流（speed > 100，30s 冷却去重）。
 *
 * 运行参数：--kafka.bootstrap localhost:9092 --topic.in ods.vehicle.gps --topic.out dwd.vehicle.gps.clean
 */
public class GpsTrajectoryStreamJob {

    private static final double DRIFT_THRESHOLD_KM = 0.6;
    private static final double EARTH_RADIUS_KM = 6371.0088;
    private static final int MAX_SPEED_KMH = 150;
    private static final int OVERSPEED_KMH = 100;
    private static final long ALERT_COOLDOWN_MS = 30_000L;

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60_000);                       // 60s checkpoint
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30_000);

        String brokers = getArg(args, "--kafka.bootstrap", "localhost:9092");
        String topicIn = getArg(args, "--topic.in", "ods.vehicle.gps");
        String topicOut = getArg(args, "--topic.out", "dwd.vehicle.gps.clean");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topicIn)
                .setGroupId("flink-gps-clean")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<JSONObject> gpsStream = env
                .fromSource(source, WatermarkStrategy
                        .<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))   // 5s 水位线容忍乱序
                        .withTimestampAssigner((SerializableTimestampAssigner<String>)
                                (line, ts) -> JSONObject.parseObject(line).getLongValue("eventTime")),
                        "gps-source")
                .map((MapFunction<String, JSONObject>) JSONObject::parseObject)
                .name("parse-json");

        // 主流程：清洗 → 输出 Kafka
        DataStream<String> cleaned = gpsStream
                .keyBy(e -> e.getInteger("vehicleId"))
                .process(new GpsCleanFunction())
                .name("gps-clean-keyed");

        cleaned.addSink(new KafkaSinkOut(topicOut, brokers)).name("kafka-out");

        // 旁路：超速告警（侧输出）
        DataStream<String> overspeed = gpsStream
                .keyBy(e -> e.getInteger("vehicleId"))
                .process(new OverspeedAlertFunction())
                .name("overspeed-alert");

        overspeed.addSink(new KafkaSinkOut("alert.event", brokers)).name("alert-out");

        env.execute("GpsTrajectoryStreamJob");
    }

    /**
     * 轨迹清洗：KeyedState 前序点 + Haversine 漂移检测。
     * 漂移点保留打标 isDrift=1（下游轨迹修复算法可回填），速度非法打标 isInvalid=1。
     */
    static class GpsCleanFunction extends KeyedProcessFunction<Integer, JSONObject, String> {
        private transient ValueState<JSONObject> lastPoint;

        @Override
        public void open(Configuration parameters) {
            lastPoint = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("last-point", JSONObject.class));
        }

        @Override
        public void processElement(JSONObject p, Context ctx, Collector<String> out) throws Exception {
            boolean drift = false;
            boolean invalid = false;
            JSONObject prev = lastPoint.value();
            if (prev != null) {
                double dist = haversine(prev.getDouble("lat"), prev.getDouble("lng"),
                        p.getDouble("lat"), p.getDouble("lng"));
                drift = dist > DRIFT_THRESHOLD_KM;
                invalid = dist <= 0;   // 完全重复点
            }
            double speed = p.getDouble("speedKmh");
            invalid = invalid || speed < 0 || speed > MAX_SPEED_KMH;

            p.put("isDrift", drift ? 1 : 0);
            p.put("isInvalid", invalid ? 1 : 0);
            p.put("processTime", System.currentTimeMillis());
            lastPoint.update(p);
            out.collect(p.toJSONString());
        }
    }

    /** 超速告警：单车 30s 冷却窗口去重（KeyedState 记录上次告警时间）。 */
    static class OverspeedAlertFunction extends KeyedProcessFunction<Integer, JSONObject, String> {
        private transient ValueState<Long> lastAlertTs;

        @Override
        public void open(Configuration parameters) {
            lastAlertTs = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("last-alert", Long.class));
        }

        @Override
        public void processElement(JSONObject p, Context ctx, Collector<String> out) throws Exception {
            if (p.getDouble("speedKmh") <= OVERSPEED_KMH) {
                return;
            }
            long now = System.currentTimeMillis();
            Long last = lastAlertTs.value();
            if (last != null && now - last < ALERT_COOLDOWN_MS) {
                return;   // 冷却期内不重复告警
            }
            lastAlertTs.update(now);
            JSONObject alert = new JSONObject();
            alert.put("type", "OVERSPEED");
            alert.put("level", "HIGH");
            alert.put("vehicleId", p.getInteger("vehicleId"));
            alert.put("speed", p.getDouble("speedKmh"));
            alert.put("ts", now);
            out.collect(alert.toJSONString());
        }
    }

    /** Kafka 输出 Sink（生产中可直接用 FlinkKafkaProducer，这里封装统一告警流）。 */
    static class KafkaSinkOut extends RichSinkFunction<String> {
        private final String topic;
        private final String brokers;

        KafkaSinkOut(String topic, String brokers) {
            this.topic = topic;
            this.brokers = brokers;
        }

        @Override
        public void open(Configuration parameters) {
            Properties props = new Properties();
            props.setProperty("bootstrap.servers", brokers);
            props.setProperty("acks", "1");
            // 生产使用 FlinkKafkaProducer<>, 此处省略真实连接(演示环境由 server/ 模拟)
        }

        @Override
        public void invoke(String value, Context context) {
            System.out.println("[out:" + topic + "] " + value);
        }
    }

    /** Haversine 球面距离（km）。 */
    static double haversine(double lat1, double lng1, double lat2, double lng2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLng = Math.toRadians(lng2 - lng1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLng / 2) * Math.sin(dLng / 2);
        return 2 * EARTH_RADIUS_KM * Math.asin(Math.sqrt(a));
    }

    private static String getArg(String[] args, String key, String def) {
        for (int i = 0; i < args.length - 1; i++) {
            if (key.equals(args[i])) {
                return args[i + 1];
            }
        }
        return def;
    }
}
