package com.logistics.platform.sim;

import com.logistics.platform.util.GeoUtil;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * 虚拟城市路网定义（演示环境时空数据底座）。
 * 以经纬度网格模拟主干路网：车辆沿路口间的路段行驶（曼哈顿路径），
 * 前端画布按同一坐标系渲染路网与实时车辆位置。
 */
public final class GeoCity {

    public static final double MIN_LNG = 120.08, MAX_LNG = 120.72;
    public static final double MIN_LAT = 36.07, MAX_LAT = 36.44;

    /** 东西向主干道（纬度线）。 */
    public static final double[] H_ROADS = {36.10, 36.18, 36.26, 36.34, 36.42};
    /** 南北向主干道（经度线）。 */
    public static final double[] V_ROADS = {120.10, 120.22, 120.34, 120.46, 120.58, 120.70};

    private GeoCity() {
    }

    /** 路网路段（前端画布渲染用）：每条路段 = [起点, 终点] 的经纬度对。 */
    public static List<double[][]> roadSegments() {
        List<double[][]> segs = new ArrayList<>();
        for (double lat : H_ROADS) {
            for (int i = 0; i < V_ROADS.length - 1; i++) {
                segs.add(new double[][]{{V_ROADS[i], lat}, {V_ROADS[i + 1], lat}});
            }
        }
        for (double lng : V_ROADS) {
            for (int i = 0; i < H_ROADS.length - 1; i++) {
                segs.add(new double[][]{{lng, H_ROADS[i]}, {lng, H_ROADS[i + 1]}});
            }
        }
        return segs;
    }

    /** 随机路网路口（车辆路径规划锚点）。 */
    public static double[] randomIntersection(Random rnd) {
        double lng = V_ROADS[rnd.nextInt(V_ROADS.length)];
        double lat = H_ROADS[rnd.nextInt(H_ROADS.length)];
        return new double[]{lng, lat};
    }

    /** 生成一条随机行驶路线：起点 → 沿网格随机游走 n 段 → 终点。 */
    public static List<double[]> randomRoute(Random rnd) {
        List<double[]> route = new ArrayList<>();
        double[] start = randomIntersection(rnd);
        route.add(new double[]{start[0], start[1]});
        int hops = 4 + rnd.nextInt(5);
        for (int h = 0; h < hops; h++) {
            double[] prev = route.get(route.size() - 1);
            double nextLng = prev[0], nextLat = prev[1];
            if (rnd.nextBoolean()) {
                int i = indexOf(V_ROADS, prev[0]);
                int j = i + (rnd.nextBoolean() ? 1 : -1);
                nextLng = V_ROADS[Math.max(0, Math.min(V_ROADS.length - 1, j))];
            } else {
                int i = indexOf(H_ROADS, prev[1]);
                int j = i + (rnd.nextBoolean() ? 1 : -1);
                nextLat = H_ROADS[Math.max(0, Math.min(H_ROADS.length - 1, j))];
            }
            route.add(new double[]{nextLng, nextLat});
        }
        return route;
    }

    /** 生成"当前位置 → 目标路口"的直线行驶路线。 */
    public static List<double[]> routeTo(double[] from, double[] target) {
        List<double[]> route = new ArrayList<>();
        route.add(new double[]{from[0], from[1]});
        route.add(new double[]{target[0], target[1]});
        return route;
    }

    private static int indexOf(double[] arr, double v) {
        for (int i = 0; i < arr.length; i++) {
            if (Math.abs(arr[i] - v) < 1e-9) return i;
        }
        return 0;
    }

    /** 随机目的地（城市边缘或物流园区附近，模拟跨区运输）。 */
    public static double[] randomDestination(Random rnd) {
        double[] p = randomIntersection(rnd);
        // 向边缘偏移，体现干线运输
        double edgeLng = rnd.nextBoolean() ? MIN_LNG + 0.01 : MAX_LNG - 0.01;
        double edgeLat = rnd.nextBoolean() ? MIN_LAT + 0.01 : MAX_LAT - 0.01;
        return rnd.nextBoolean() ? new double[]{edgeLng, p[1]} : new double[]{p[0], edgeLat};
    }

    /** 两点距离（km）。 */
    public static double distKm(double[] a, double[] b) {
        return GeoUtil.distanceKm(a[1], a[0], b[1], b[0]);
    }
}
