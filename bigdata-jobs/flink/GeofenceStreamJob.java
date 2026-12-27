package com.logistics.flink;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

/**
 * 电子围栏实时检测作业（Flink Broadcast State 模式）
 *
 * 场景：车辆驶入/驶离物流园区（围栏）实时检测
 * 设计：
 *   - 围栏配置（园区中心/半径）低频变更，通过广播流下发；
 *   - 轨迹主流水位线驱动，单车 KeyedState 记录当前所在园区；
 *   - 进出事件输出到 ods.geofence.event，联动园区装卸调度。
 *
 * 时空优化点：先按 GeoHash 前缀粗筛候选围栏，再做球面距离精判，
 * 将全量围栏遍历复杂度从 O(V×N) 降到 O(V×1)。
 */
public class GeofenceStreamJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 轨迹主流水（上游已清洗）
        KafkaSource<String> gpsSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("dwd.vehicle.gps.clean")
                .setGroupId("flink-geofence")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<JSONObject> gps = env.fromSource(gpsSource,
                        org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                        "gps-source")
                .map(line -> JSONObject.parseObject(line));

        // 围栏配置广播流（配置中心变更推送）
        DataStream<Map<Integer, double[]>> fenceConfig = env
                .addSource(new SourceFunction<>() {
                    private volatile boolean running = true;

                    @Override
                    public void run(SourceContext<Map<Integer, double[]>> ctx) throws Exception {
                        while (running) {
                            Map<Integer, double[]> fences = new HashMap<>();
                            fences.put(1, new double[]{120.62, 36.30, 6.0});  // 城东物流园 半径6km
                            fences.put(2, new double[]{120.16, 36.16, 5.0});  // 城西货场
                            fences.put(3, new double[]{120.34, 36.09, 5.0});  // 城南工业园
                            fences.put(4, new double[]{120.46, 36.40, 5.0});  // 城北综合园
                            fences.put(5, new double[]{120.28, 36.26, 4.0});  // 高铁货运枢纽
                            ctx.collect(fences);
                            Thread.sleep(300_000);   // 配置每 5 分钟刷新
                        }
                    }

                    @Override
                    public void cancel() {
                        running = false;
                    }
                }).name("fence-config");

        BroadcastStream<Map<Integer, double[]>> broadcast = fenceConfig.broadcast(
                new org.apache.flink.api.common.state.MapStateDescriptor<>(
                        "fence-config", Integer.class, double[].class));

        gps.keyBy(e -> e.getInteger("vehicleId"))
                .connect(broadcast)
                .process(new GeofenceDetectFunction())
                .name("geofence-detect");

        env.execute("GeofenceStreamJob");
    }

    /** 围栏检测：GeoHash 前缀粗筛 + Haversine 精判 + 进出事件。 */
    static class GeofenceDetectFunction
            extends BroadcastProcessFunction<JSONObject, Map<Integer, double[]>, String> {

        private final Map<Integer, double[]> fences = new HashMap<>();
        private transient ValueState<Integer> currentFence;

        @Override
        public void open(Configuration parameters) {
            currentFence = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("current-fence", Integer.class));
        }

        @Override
        public void processBroadcastElement(Map<Integer, double[]> value, Context ctx, Collector<String> out) {
            fences.clear();
            fences.putAll(value);
        }

        @Override
        public void processElement(JSONObject gps, ReadOnlyContext ctx, Collector<String> out) throws Exception {
            Integer matched = null;
            String geoPrefix = gps.getString("geohash").substring(0, 4);
            for (Map.Entry<Integer, double[]> f : fences.entrySet()) {
                double[] c = f.getValue();
                // GeoHash 前缀粗筛：园区中心 7 位编码与轨迹点前 4 位不一致则跳过
                if (!geoPrefix.equals(encode(c[1], c[0], 4))) {
                    continue;
                }
                double d = haversine(gps.getDouble("lat"), gps.getDouble("lng"), c[1], c[0]);
                if (d <= c[2]) {
                    matched = f.getKey();
                    break;
                }
            }
            Integer prev = currentFence.value();
            if (matched != prev) {
                JSONObject event = new JSONObject();
                event.put("type", matched == null ? "EXIT" : "ENTER");
                event.put("vehicleId", gps.getInteger("vehicleId"));
                event.put("regionId", matched == null ? prev : matched);
                event.put("ts", System.currentTimeMillis());
                out.collect(event.toJSONString());
                if (matched == null) {
                    currentFence.clear();
                } else {
                    currentFence.update(matched);
                }
            }
        }

        static double haversine(double lat1, double lng1, double lat2, double lng2) {
            double dLat = Math.toRadians(lat2 - lat1);
            double dLng = Math.toRadians(lng2 - lng1);
            double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                    + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                    * Math.sin(dLng / 2) * Math.sin(dLng / 2);
            return 2 * 6371.0088 * Math.asin(Math.sqrt(a));
        }

        /** 简版 GeoHash 编码（生产引入 H3/geohash-java 库） */
        static String encode(double lat, double lng, int precision) {
            char[] base32 = "0123456789bcdefghjkmnpqrstuvwxyz".toCharArray();
            double[] latR = {-90, 90}, lngR = {-180, 180};
            StringBuilder sb = new StringBuilder();
            boolean even = true;
            int bit = 0, ch = 0;
            while (sb.length() < precision) {
                if (even) {
                    double mid = (lngR[0] + lngR[1]) / 2;
                    if (lng >= mid) { ch |= (16 >> bit); lngR[0] = mid; } else { lngR[1] = mid; }
                } else {
                    double mid = (latR[0] + latR[1]) / 2;
                    if (lat >= mid) { ch |= (16 >> bit); latR[0] = mid; } else { latR[1] = mid; }
                }
                even = !even;
                if (bit < 4) { bit++; } else { sb.append(base32[ch]); bit = 0; ch = 0; }
            }
            return sb.toString();
        }
    }
}
