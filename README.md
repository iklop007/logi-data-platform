# 智运物流数据平台（LogiData）

面向物流调度业务的全链路数据平台：**实时数据链路（Kafka+Flink） + 离线数仓（Hive+Spark） + 司机画像/标签 + 智能调度 + 数据质量治理 + 特征工程**，
覆盖车辆、司机、货源、订单四大主题域，前后端一体化交付。

```
Logistics/
├── server/            ★ 可运行演示应用（Spring Boot 3 + Java 17 + H2，开箱即用）
│   ├── src/main/java/com/logistics/platform/
│   │   ├── sim/           类 Kafka 事件总线 + 类 Flink 流处理作业 + GPS/订单实时模拟器
│   │   ├── service/       智能调度打分 / 司机画像标签 / DQC / 数仓 ETL 调度 / 特征库
│   │   ├── controller/    REST API（驾驶舱全部数据接口）
│   │   └── util/          GeoHash / Haversine 时空计算
│   └── src/main/resources/
│       ├── schema.sql     数仓五层模型（ODS/DWD/DWS/ADS/DIM，与生产 Hive DDL 同构）
│       └── static/        前端驾驶舱（原生 ES Module + ECharts，蓝/黄/绿/白主题）
├── bigdata-jobs/     ★ 生产级大数据作业（集群部署用，不影响演示运行）
│   ├── hive/          ODS→ADS 全套建表 DDL + 分层 ETL SQL
│   ├── spark/         Scala：司机画像 / 轨迹清洗修复 / 特征工程
│   ├── flink/         Java：GPS 轨迹清洗 / 电子围栏 / 订单状态机
│   └── python/        数据质量巡检 DQC / 特征分析（PSI 漂移检测）
└── docs/              架构设计 / 数仓建模规范 / 数据字典 / 质量治理 / 调度算法
```

## 快速开始（3 分钟跑起来）

```bash
cd server
mvn spring-boot:run
# 打开浏览器 → http://localhost:8080
# （可选）SQL 控制台 → http://localhost:8080/h2-console  (JDBC URL: jdbc:h2:mem:logi_warehouse)
```

启动即自动完成：7 日历史数据播种 → 实时模拟引擎预热 10 分钟轨迹/订单 → 驾驶舱数据流动。

## 驾驶舱六大页面

| 页面 | 内容 |
|---|---|
| 📊 数据总览 | 8 项核心 KPI、7 日订单趋势、订单状态/车队状态分布、区域货源热度、分层数据量、实时告警流 |
| 🚛 车辆监控 | Canvas 实时路网地图（30 台车辆平滑行驶）、电子围栏、点选车辆看 30 分钟轨迹（漂移点红色标注）、GeoHash 时空索引 |
| 👤 司机画像 | 五维评分雷达（准点/安全/服务/效率/活跃/疲劳）、四类标签体系（基础属性/行为统计/模型预测/时空特征）、7 日行为趋势 |
| 📦 货源与订单 | 货源池"智能调度"交互（候选车辆特征分解打分 → 确认派单）、订单全生命周期流转、派单打分明细复盘 |
| ⚡ 实时链路 | Kafka Topic 逐秒速率、Flink 算子吞吐/延迟/反压、水位线、10s 窗口聚合结果、链路架构 |
| 🗄️ 数仓与质量 | 分层血缘图、ETL 任务调度状态（含失败重试）、DQC 五类规则巡检结果、特征库目录与样本、数据治理台账 |

## 演示亮点（与生产架构一一对应）

| 生产组件 | 演示实现 | 代码位置 |
|---|---|---|
| Kafka | EventBus（topic 订阅 + 速率统计） | sim/EventBus |
| Flink 作业 | StreamJobs（轨迹清洗/超速告警/窗口聚合/订单落库） | sim/StreamJobs |
| 车联网数据源 | RealtimeSimulator（虚拟路网行驶 + 漂移/乱序脏数据注入 + 围栏进出 + 订单洪峰） | sim/RealtimeSimulator |
| Hive 数仓 | H2 内存库，同构五层模型 + 真实分层聚合 | schema.sql |
| Airflow 调度 | 15s/轮 ETL 任务（耗时/影响行数/失败重试） | service/WarehouseService |
| DQC 巡检 | 五类规则每 60s 巡检，失败触发告警 | service/DqcService |
| 画像标签 | 五维评分 + 规则/统计打标，落 ads_driver_profile | service/ProfileService |
| 智能调度 | 距离/载重/司机/ETA 四特征加权打分，打分明细留痕 | service/DispatchService |

**交互验证**：货源池点击"智能调度"→ 查看候选车辆打分分解 → 确认派单 → 订单进入
待接单→已接单→装货中→运输中→已送达流转（地图上车辆同步驶向园区/目的地）。

**数据故事线**：超速告警（HIGH）、轨迹漂移清洗（MEDIUM）、围栏进出（INFO）实时产生；
订单洪峰时运力不足 → 排队超时 → 调度失败 + DQC 时效 SLA 告警，全链路可观测。

## 生产作业构建（可选）

```bash
cd bigdata-jobs
mvn -Pspark,flink package    # 需要网络下载依赖；集群提交示例见各作业文件头注释
```

## 技术栈

Java 17 · Spring Boot 3 · Scala 2.12 · Spark 3.5 · Flink 1.18 · Hive 3.x · Kafka · Python · H2 · ECharts

> 主题色：蓝（主）· 黄（强调/警示）· 绿（正向）· 白（基底）；图表调色板通过 CVD 色觉缺陷模拟验证（OKLab ΔE ≥ 8）。
