package com.logistics.platform;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 智运物流数据平台 · 演示应用入口
 *
 * 架构说明（演示环境，生产链路见 bigdata-jobs/）：
 *   1. 数仓: H2 内存库承载 ODS/DWD/DWS/ADS/DIM 五层模型，与生产 Hive DDL 对齐；
 *   2. 实时: 内置 EventBus 模拟 Kafka 消息队列（topic 生产/消费、速率统计），
 *      StreamJobs 以 Flink DataStream 作业的组织方式订阅 topic 完成清洗/告警/围栏/订单流转；
 *   3. 调度: Spring @Scheduled 模拟 Airflow 调度，周期性驱动分层 ETL 与 DQC 检查；
 *   4. 应用: REST API 面向前端驾驶舱（车辆监控/司机画像/智能调度/数据质量/链路监控）。
 */
@SpringBootApplication
@EnableScheduling
public class LogisticsApplication {

    public static void main(String[] args) {
        SpringApplication.run(LogisticsApplication.class, args);
    }
}
