package com.logistics.platform.util;

/**
 * GeoHash 时空索引工具（base32, 标准算法）。
 * 用于车辆轨迹点的空间编码，支撑轨迹邻近查询与热点区域聚合，
 * 与生产环境时空数据处理（H3/GeoHash + 轨迹压缩）思路一致。
 */
public final class GeoHash {

    private static final char[] BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz".toCharArray();
    private static final int[] BITS = {16, 8, 4, 2, 1};

    private GeoHash() {
    }

    /**
     * 将经纬度编码为指定精度的 GeoHash 字符串。
     *
     * @param lat       纬度
     * @param lng       经度
     * @param precision 精度（字符数，5~7 约覆盖 5km~150m 粒度）
     */
    public static String encode(double lat, double lng, int precision) {
        double[] latR = {-90.0, 90.0};
        double[] lngR = {-180.0, 180.0};
        StringBuilder sb = new StringBuilder(precision);
        boolean even = true; // 经度优先
        int bit = 0, ch = 0;
        while (sb.length() < precision) {
            if (even) {
                double mid = (lngR[0] + lngR[1]) / 2;
                if (lng >= mid) { ch |= BITS[bit]; lngR[0] = mid; } else { lngR[1] = mid; }
            } else {
                double mid = (latR[0] + latR[1]) / 2;
                if (lat >= mid) { ch |= BITS[bit]; latR[0] = mid; } else { latR[1] = mid; }
            }
            even = !even;
            if (bit < 4) { bit++; } else {
                sb.append(BASE32[ch]);
                bit = 0;
                ch = 0;
            }
        }
        return sb.toString();
    }

    /**
     * 解码 GeoHash 为经纬度范围（包围盒）。
     */
    public static double[] decode(String geohash) {
        double[] latR = {-90.0, 90.0};
        double[] lngR = {-180.0, 180.0};
        boolean even = true;
        for (char c : geohash.toCharArray()) {
            int idx = indexOf(c);
            for (int i = 0; i < 5; i++) {
                boolean on = (idx & BITS[i]) != 0;
                if (even) {
                    double mid = (lngR[0] + lngR[1]) / 2;
                    if (on) lngR[0] = mid; else lngR[1] = mid;
                } else {
                    double mid = (latR[0] + latR[1]) / 2;
                    if (on) latR[0] = mid; else latR[1] = mid;
                }
                even = !even;
            }
        }
        return new double[]{(latR[0] + latR[1]) / 2, (lngR[0] + lngR[1]) / 2};
    }

    private static int indexOf(char c) {
        for (int i = 0; i < BASE32.length; i++) {
            if (BASE32[i] == c) return i;
        }
        throw new IllegalArgumentException("invalid geohash char: " + c);
    }
}
