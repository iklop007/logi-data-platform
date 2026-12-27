package com.logistics.platform.util;

/**
 * 时空计算工具：Haversine 球面距离 / 方位角。
 */
public final class GeoUtil {

    private static final double EARTH_RADIUS_KM = 6371.0088;

    private GeoUtil() {
    }

    /** 两点间球面距离（km）。 */
    public static double distanceKm(double lat1, double lng1, double lat2, double lng2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLng = Math.toRadians(lng2 - lng1);
        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLng / 2) * Math.sin(dLng / 2);
        return 2 * EARTH_RADIUS_KM * Math.asin(Math.sqrt(a));
    }

    /** 由起终点计算方位角（0~360，正北为 0）。 */
    public static double bearing(double lat1, double lng1, double lat2, double lng2) {
        double φ1 = Math.toRadians(lat1), φ2 = Math.toRadians(lat2);
        double dλ = Math.toRadians(lng2 - lng1);
        double y = Math.sin(dλ) * Math.cos(φ2);
        double x = Math.cos(φ1) * Math.sin(φ2) - Math.sin(φ1) * Math.cos(φ2) * Math.cos(dλ);
        return (Math.toDegrees(Math.atan2(y, x)) + 360) % 360;
    }

    /** 沿方位角前进 distKm 后的经纬度。 */
    public static double[] move(double lat, double lng, double bearingDeg, double distKm) {
        double φ1 = Math.toRadians(lat), λ1 = Math.toRadians(lng);
        double θ = Math.toRadians(bearingDeg);
        double δ = distKm / EARTH_RADIUS_KM;
        double φ2 = Math.asin(Math.sin(φ1) * Math.cos(δ) + Math.cos(φ1) * Math.sin(δ) * Math.cos(θ));
        double λ2 = λ1 + Math.atan2(Math.sin(θ) * Math.sin(δ) * Math.cos(φ1),
                Math.cos(δ) - Math.sin(φ1) * Math.sin(φ2));
        return new double[]{Math.toDegrees(φ2), Math.toDegrees(λ2)};
    }
}
