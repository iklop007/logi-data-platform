package com.logistics.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 司机画像离线作业（ADS 层，Airflow 每日 04:00 调度）
 *
 * 职责：
 *   1. 基于 DWS 司机日汇总近 7 日行为计算五维评分（准点/安全/服务/效率/活跃/疲劳）；
 *   2. 规则 + 统计混合打标，产出画像宽表 ads_driver_profile；
 *   3. 标签明细落 driver_tag，支撑标签圈选与调度打分。
 *
 * 提交示例：
 *   spark-submit --class com.logistics.spark.DriverProfileJob \
 *     --master yarn --deploy-mode cluster \
 *     --driver-memory 2g --executor-memory 6g --executor-cores 2 --num-executors 8 \
 *     logi-data-jobs-1.0.0.jar 2026-12-27
 */
object DriverProfileJob {

  def main(args: Array[String]): Unit = {
    val bizdate = if (args.length > 0) args(0) else yesterday()
    val spark = SparkSession.builder()
      .appName(s"DriverProfileJob-$bizdate")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.sql.adaptive.enabled", "true")          // AQE 动态合并小分区
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .enableHiveSupport()
      .getOrCreate()

    try {
      val profile = buildProfile(spark, bizdate)
      // ADS 画像宽表（分区覆盖写）
      profile.write.mode("overwrite")
        .insertInto("ads.ads_driver_profile")

      // 标签明细表
      val tags = profile
        .select($"driver_id",
          explode(split($"tags", ",")).as("tag_name"),
          lit(bizdate).as("dt"))
        .select($"driver_id", $"tag_name",
          when($"tag_name".isin("新司机", "老司机", "成长期", "冷链专长"), "基础属性")
            .when($"tag_name".isin("疲劳预警"), "模型预测")
            .otherwise("行为统计").as("tag_type"))
        .withColumn("weight", lit(0.9))
      tags.write.mode("overwrite").insertInto("dim.driver_tag")

      spark.sql(s"ALTER TABLE ads.ads_driver_profile DROP IF EXISTS PARTITION (dt='$bizdate')")
    } finally {
      spark.stop()
    }
  }

  /** 五维评分 + 规则打标（评分权重：准点0.30 安全0.25 服务0.20 效率0.15 活跃0.10） */
  private def buildProfile(spark: SparkSession, bizdate: String): DataFrame = {
    import spark.implicits._

    // 近 7 日行为汇总（DWS 层）
    val stat = spark.sql(
      s"""
         |SELECT
         |  driver_id,
         |  SUM(order_cnt)            AS orders_7d,
         |  AVG(ontime_rate)          AS ontime_7d,
         |  AVG(rating_avg)           AS rating_7d,
         |  SUM(active_min)           AS active_7d,
         |  SUM(overspeed_cnt)        AS overspeed_7d,
         |  SUM(mileage_km)           AS mileage_7d
         |FROM dws.dws_driver_daily
         |WHERE dt BETWEEN date_sub('$bizdate', 6) AND '$bizdate'
         |GROUP BY driver_id
         |""".stripMargin)

    val base = spark.sql(
      s"""
         |SELECT driver_id, driver_name, level_id, work_years, specialty, rating
         |FROM dwd.dwd_driver_info WHERE dt = '$bizdate'
         |""".stripMargin)

    val scored = base.join(stat, Seq("driver_id"), "left")
      .na.fill(0.9, Seq("ontime_7d")).na.fill(4.6, Seq("rating_7d"))
      .na.fill(0L, Seq("orders_7d", "active_7d", "overspeed_7d", "mileage_7d"))
      .withColumn("ontime_score", round(least(lit(100), greatest(lit(40), col("ontime_7d") * 100)), 1))
      .withColumn("safety_score", round(least(lit(100), greatest(lit(40), lit(100) - col("overspeed_7d") * 3)), 1))
      .withColumn("service_score", round(least(lit(100), greatest(lit(40), col("rating_7d") * 20)), 1))
      .withColumn("efficiency_score", round(least(lit(100), greatest(lit(40), col("orders_7d") / 7 * 15 + 40)), 1))
      .withColumn("active_score", round(least(lit(100), greatest(lit(30), col("active_7d") / (7 * 480.0) * 100)), 1))
      .withColumn("fatigue_score", round(least(lit(100), greatest(lit(20), col("active_7d") / (7 * 480.0) * 100)), 1))

    // 综合分与等级联动
    val withScore = scored
      .withColumn("score", round(
        col("ontime_score") * 0.30 + col("safety_score") * 0.25
          + col("service_score") * 0.20 + col("efficiency_score") * 0.15
          + col("active_score") * 0.10, 1))
      .withColumn("level_id",
        when(col("score") >= 90, 4).when(col("score") >= 80, 3).when(col("score") >= 60, 2).otherwise(1))

    // 规则打标（concat_ws 聚合为标签串）
    val tagCols = Seq(
      when(col("work_years") < 2, "新司机").when(col("work_years") >= 8, "老司机").otherwise("成长期"),
      when(col("safety_score") >= 95, "安全标兵").otherwise(lit(null)),
      when(col("efficiency_score") >= 85, "高效司机").otherwise(lit(null)),
      when(col("service_score") >= 92, "服务之星").otherwise(lit(null)),
      when(col("ontime_score") >= 95, "准点大王").otherwise(lit(null)),
      when(col("fatigue_score") >= 85, "疲劳预警").otherwise(lit(null)),
      when(col("overspeed_7d") >= 5, "超速关注").otherwise(lit(null)),
      when(col("specialty").contains("冷链"), "冷链专长").otherwise(lit(null))
    )

    withScore
      .withColumn("tags", array_remove(array(tagCols: _*), null))
      .withColumn("tags", concat_ws(",", col("tags")))
      .withColumn("dt", lit(bizdate))
      .select("driver_id", "driver_name", "level_id", "score", "ontime_score", "safety_score",
        "service_score", "efficiency_score", "active_score", "fatigue_score", "tags", "dt")
  }

  private def yesterday(): String = {
    java.time.LocalDate.now().minusDays(1).toString
  }
}
