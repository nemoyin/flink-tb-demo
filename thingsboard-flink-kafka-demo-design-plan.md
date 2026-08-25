# ThingsBoard + Flink + Kafka 实时计算 Demo Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在不改变现有 ThingsBoard 设备接入与基础存储主链路的前提下，建设一套可演示、可测试、可回放的 Flink 实时指标计算闭环。

**Architecture:** ThingsBoard 规则链将标准化遥测复制到独立 Kafka Topic；Flink 基于事件时间完成数据质量、窗口指标和持续超限计算；结果写入 Kafka，由 TB Adapter 通过 ThingsBoard Gateway MQTT API 批量回写，现有规则链负责告警创建、通知和处置。

**Tech Stack:** Java 17、Apache Flink 1.20.x LTS、Flink Kafka Connector 3.x-1.20、Kafka 3.x/4.x、Spring Boot 3.3.x、Eclipse Paho MQTT v5、Jackson、JUnit 5、Testcontainers、Maven、Docker Compose、Prometheus/Grafana。

> 具体补丁版本号（原拟 Flink `1.20.5`、Connector `3.4.0-1.20`）未经核实，必须由 Task 1 Step 2 验证后回填本节，验证前不得作为既定事实引用。

**Spec:** 本文件第 1～13 节为内嵌设计规格，第 14～18 节为实施任务、排期、验收、风险和演进计划。

## Global Constraints

- 不消费、不修改 ThingsBoard 内部 Kafka Topic，只使用独立业务 Topic。
- 不替换现有 ThingsBoard 规则链、时序数据库、设备模型和告警闭环。
- Demo 只处理低中频标准遥测；100～1000 Hz 原始波形仅预留分帧 Topic，不纳入首期闭环。
- 所有计算以设备采集时间 `eventTime` 为准，允许最大乱序 5 秒。
- Kafka 消息必须携带 `schemaVersion`、`eventId`、`bridgeId`、`sensorId` 和 `eventTime`。
- Flink 不直接调用 ThingsBoard HTTP/MQTT 接口；所有回写经独立 `tb-adapter` 完成。
- 结果回写采用幂等键，指标幂等键为 `bridgeId + sensorId + metricCode + windowType + windowStart + algorithmVersion`。`sensorId` 在跨桥梁场景下不唯一，必须由 `bridgeId` 限定；`windowType` 区分 `10s` 与 `60s` 两类窗口结果。
- 配置和凭据全部通过环境变量注入，不进入代码、镜像或 Git。
- Demo 性能目标分两档，不得混为一谈：**Flink 子系统容量摸底**由模拟器直写 Kafka、绕过 ThingsBoard，达到 10,000 条/秒持续 30 分钟；**真实链路验收**经 ThingsBoard 规则链，按 Demo 实际业务规模（100 测点 × 1 Hz ≈ 100 条/秒）验证端到端 P95 延迟不超过 5 秒。

---

## 1. 建设背景

现有链路已经稳定运行：

```text
设备 → MQTT → ThingsBoard → Kafka内部队列 → 规则链 → 时序数据库 → Dashboard/告警
```

现有规则链继续承担单条消息解析、元数据补充、简单过滤、存储路由和告警处置。新增 Flink 子系统只解决规则链不擅长的计算：

- 事件时间窗口；
- 历史状态维护；
- 1 秒、10 秒、1 分钟多级聚合；
- 持续超限；
- 跨测点关联；
- 消息回放和历史重算；
- 复杂实时指标扩展。

## 2. Demo 范围

### 2.1 本期实现

选择一座测试桥梁、20～100 个真实或模拟测点，覆盖温度、应变、位移和加速度秒级特征四类遥测。

实现以下计算：

1. 10 秒滚动窗口：平均值、最大值、最小值、标准差、RMS、峰峰值、有效数据量；
2. 60 秒滑动窗口、10 秒输出一次：移动平均、变化率、数据完整率；
3. 数据质量：重复、乱序、非法值、采样中断；
4. 持续超限：连续 30 秒超过上限生成候选告警，连续 60 秒低于恢复阈值生成恢复事件；
5. 将计算指标和告警状态回写原 ThingsBoard 设备；
6. ThingsBoard Dashboard 展示原始值、实时指标、质量状态和告警状态。

### 2.2 本期不实现

- FFT、PSD、模态识别、小波分析；
- 原始高频波形全量计算；
- 多桥梁生产级容量规划；
- 替换 ThingsBoard 时序数据库；
- 自研告警工单和通知中心；
- 动态规则配置平台；
- 机器学习模型训练和在线推理。

## 3. 总体架构

```mermaid
flowchart TD
    A["桥梁设备"] --> B["ThingsBoard MQTT"]
    B --> C["现有规则链"]
    C --> D["现有时序数据库"]
    C --> E["Kafka 外部节点"]
    E --> F["bridge.telemetry.standard.v1"]
    F --> G["Flink 实时计算 Job"]
    G --> H["bridge.metric.realtime.v1"]
    G --> I["bridge.alarm.candidate.v1"]
    G --> J["bridge.compute.dlq.v1"]
    H --> K["TB Adapter"]
    I --> K
    K --> L["Gateway MQTT API"]
    L --> C
```

### 3.1 关键原则

- **旁路接入：** 原有存储链路与新增计算链路并行，Flink 停机不影响设备上报。
- **独立契约：** Rule Chain 输出统一业务消息，不暴露 ThingsBoard 内部消息结构。
- **异步回写：** Flink 只写 Kafka，避免 ThingsBoard 接口延迟造成 Flink 反压。
- **业务幂等：** Kafka 到 Flink 使用 Checkpoint；回写 ThingsBoard 使用业务幂等键去重。
- **渐进迁移：** 首期保留全部原有逻辑，验收后再逐项迁移复杂计算。

## 4. 模块设计

| 模块 | 职责 | 输入 | 输出 |
|---|---|---|---|
| ThingsBoard Rule Chain | 标准化、补充实体元数据、复制消息 | 设备遥测 | `bridge.telemetry.standard.v1` |
| `flink-job` | 校验、事件时间、水位线、窗口计算、持续超限 | 标准遥测 Topic | 指标、告警、DLQ Topic |
| `tb-adapter` | 结果消费、幂等、批量聚合、MQTT回写、失败重试 | 指标/告警 Topic | `v1/gateway/telemetry` |
| `telemetry-simulator` | 生成正常、乱序、丢失、持续超限测试数据 | 测试场景配置 | 标准遥测 Topic |
| ThingsBoard Rule Chain | 根据回写字段创建/清除告警 | 计算结果遥测 | TB告警与Dashboard |

## 5. Kafka Topic 设计

| Topic | 分区数 | Key | 保留时间 | 用途 |
|---|---:|---|---:|---|
| `bridge.telemetry.standard.v1` | 6 | `bridgeId:sensorId` | 3天 | Flink主输入 |
| `bridge.waveform.frame.v1` | 12 | `bridgeId:channelGroup` | 1天 | 预留高频波形入口 |
| `bridge.metric.realtime.v1` | 6 | `bridgeId:sensorId` | 7天 | 实时指标结果 |
| `bridge.alarm.candidate.v1` | 3 | `bridgeId:componentId:ruleCode` | 30天 | 告警候选和恢复事件 |
| `bridge.compute.dlq.v1` | 3 | `errorCode` | 30天 | 非法消息和处理失败 |

Demo 环境统一配置：

```properties
replication.factor=按现有Kafka集群规范设置，生产不少于3
min.insync.replicas=2
compression.type=lz4
cleanup.policy=delete
```

## 6. 数据契约

### 6.1 输入消息 `TelemetryEvent`

```json
{
  "schemaVersion": "1.0",
  "eventId": "BR001-ACC001-1787625600000-12345",
  "tenantId": "tenant-001",
  "bridgeId": "BR001",
  "componentId": "SPAN02-GIRDER05",
  "deviceId": "DAQ001",
  "deviceName": "BR001-ACC001",
  "sensorId": "ACC001",
  "sensorType": "ACCELERATION_FEATURE",
  "metricCode": "acceleration_x",
  "eventTime": 1787625600000,
  "sequence": 12345,
  "sampleRate": 1,
  "value": 0.0156,
  "unit": "m/s2",
  "qualityCode": 0,
  "highLimit": 0.08,
  "recoveryLimit": 0.06
}
```

### 6.2 指标结果 `MetricResult`

```json
{
  "schemaVersion": "1.0",
  "resultId": "BR001:ACC001:acceleration_x:10s:1787625600000:v1",
  "algorithmVersion": "v1",
  "bridgeId": "BR001",
  "deviceName": "BR001-ACC001",
  "sensorId": "ACC001",
  "metricCode": "acceleration_x",
  "windowType": "10s",
  "windowStart": 1787625600000,
  "windowEnd": 1787625610000,
  "metrics": {
    "rt_avg_10s": 0.015,
    "rt_max_10s": 0.031,
    "rt_min_10s": -0.027,
    "rt_rms_10s": 0.019,
    "rt_stddev_10s": 0.006,
    "rt_peak_to_peak_10s": 0.058,
    "rt_completeness_10s": 1.0
  },
  "qualityCode": 0
}
```

字段语义约定：

- `metricCode` 是**源测点物理量编码**（如 `acceleration_x`），与输入消息 `TelemetryEvent.metricCode` 一致，不是派生指标名；
- 派生指标名（`rt_rms_10s` 等）只作为 `metrics` 映射的 Key 出现，不参与 `resultId` 构成；
- `windowType` 取值为 `10s` 或 `60s`，一条 `MetricResult` 承载同一窗口内该测点的全部派生指标；
- `resultId` 必须严格等于 `bridgeId:sensorId:metricCode:windowType:windowStart:algorithmVersion` 的拼接结果，是 `tb-adapter` 唯一幂等依据。

### 6.3 候选告警 `AlarmCandidate`

```json
{
  "schemaVersion": "1.0",
  "alarmEventId": "BR001:ACC001:ACC_HIGH:1787625600000",
  "bridgeId": "BR001",
  "componentId": "SPAN02-GIRDER05",
  "deviceName": "BR001-ACC001",
  "sensorId": "ACC001",
  "ruleCode": "ACC_HIGH",
  "level": "WARNING",
  "status": "ACTIVE",
  "firstSeen": 1787625600000,
  "lastSeen": 1787625630000,
  "observedValue": 0.092,
  "threshold": 0.08,
  "message": "加速度连续30秒超过上限"
}
```

## 7. 实时计算逻辑

### 7.1 事件时间

- 时间戳字段：`eventTime`；
- 最大乱序：5秒；
- 空闲分区检测：60秒；
- 超过水位线的严重迟到数据写入DLQ，错误码为`EVENT_TOO_LATE`；
- Kafka Offset随Flink Checkpoint提交。

### 7.2 10秒窗口指标

对`bridgeId + sensorId + metricCode`分组，使用10秒滚动窗口：

\[
RMS=\sqrt{\frac{1}{n}\sum_{i=1}^{n}x_i^2}
\]

\[
PeakToPeak=max(x)-min(x)
\]

\[
Completeness=\min\left(1,\frac{actualCount}{sampleRate\times windowSeconds}\right)
\]

当完整率低于0.8时，结果仍然输出，但`qualityCode=2`，不参与告警计算。

### 7.3 60秒趋势指标

使用60秒滑动窗口、每10秒触发一次，计算：

- 移动平均；
- 最大变化率；
- 首尾差值；
- 数据完整率；
- 线性趋势斜率。

### 7.4 持续超限状态机

```mermaid
stateDiagram-v2
    [*] --> NORMAL
    NORMAL --> PENDING: value > highLimit
    PENDING --> ACTIVE: 持续30秒
    PENDING --> NORMAL: value <= highLimit
    ACTIVE --> RECOVERING: value < recoveryLimit
    RECOVERING --> NORMAL: 持续60秒并发出CLEAR
    RECOVERING --> ACTIVE: 再次超限
```

质量码非0的数据不得触发新的结构告警，但可以维持已有告警状态，同时生成数据质量事件。

## 8. ThingsBoard 对接设计

### 8.1 出站规则链

在现有遥测保存节点旁增加一条并行分支：

```text
Save Timeseries（原有分支）
Transform Script（构造标准消息）→ Kafka External Node（新增分支）
```

新增分支失败不得阻塞原有存储。Kafka节点发送到`bridge.telemetry.standard.v1`，Kafka Key使用：

```javascript
metadata.bridgeId + ':' + metadata.sensorId
```

### 8.2 结果回写

`tb-adapter`使用一个ThingsBoard Gateway设备凭据连接MQTT，向以下Topic发送批量遥测：

```text
v1/gateway/telemetry
```

回写结构：

```json
{
  "BR001-ACC001": [
    {
      "ts": 1787625610000,
      "values": {
        "rt_avg_10s": 0.015,
        "rt_rms_10s": 0.019,
        "rt_alarm_active": true,
        "rt_alarm_code": "ACC_HIGH",
        "rt_alarm_level": "WARNING"
      }
    }
  ]
}
```

ThingsBoard内部规则链根据`rt_alarm_active`创建或清除告警，Flink不直接操作告警REST API。

## 9. 幂等、失败与恢复

### 9.1 Flink侧

- Checkpoint间隔30秒；
- Checkpoint超时5分钟；
- 同时只允许1个Checkpoint；
- 状态和Checkpoint保存到MinIO/S3兼容存储；
- **结果Sink投递语义采用`AT_LEAST_ONCE`**，去重交由Adapter的业务幂等键完成（见9.2）。原因：`EXACTLY_ONCE`依赖Kafka事务，事务只在Checkpoint完成时提交，下游在提交前不可见，端到端延迟下限即等于Checkpoint间隔（30秒），与16.2「P95不超过5秒」直接冲突。若业务要求必须使用`EXACTLY_ONCE`，则须同时：将Checkpoint间隔压缩到秒级、把P95目标放宽到35秒以上、并为下游消费者配置`isolation.level=read_committed`；
- 若启用`EXACTLY_ONCE`，必须显式设置`transaction.timeout.ms`。Flink默认将其设为1小时，超过Kafka Broker默认`transaction.max.timeout.ms`（15分钟），Job会在启动时直接失败。取值须大于Checkpoint间隔与预期最长恢复时间，且不超过Broker上限，Demo建议600000（10分钟）；
- 三个结果Sink（指标、告警、DLQ）必须使用互不相同的`transactionalIdPrefix`，前缀重复会导致事务ID冲突和相互abort；
- 解析失败、字段缺失、严重迟到消息写DLQ；
- 计算异常只影响单条数据，不终止整个Job。

### 9.2 Adapter侧

- 以`resultId`或`alarmEventId`作为幂等键，这是`AT_LEAST_ONCE`投递语义下防止重复回写的唯一手段，不得省略；
- Kafka消费者`isolation.level`须与9.1选定的投递语义匹配：`AT_LEAST_ONCE`用默认`read_uncommitted`，`EXACTLY_ONCE`必须显式设为`read_committed`，否则会读到未提交事务消息，exactly-once失效；
- Demo使用本地RocksDB或PostgreSQL表保存最近7天幂等记录；
- MQTT QoS使用1；
- 每100条或每200毫秒批量回写一次；
- 失败采用1、2、4、8、16秒指数退避；
- 重试5次后写`bridge.compute.dlq.v1`；
- ThingsBoard恢复后允许从Kafka重新消费。

## 10. 安全设计

- ThingsBoard Kafka节点使用只写账号，仅允许写入标准遥测Topic；
- Flink使用只读输入Topic、只写结果Topic的独立Kafka账号；
- TB Adapter仅持有Gateway设备凭据；
- Kafka生产环境启用SASL_SSL；
- MQTT生产环境启用TLS；
- 日志不得输出Access Token、SASL密码或完整遥测Payload；
- 环境变量文件只提供`.env.example`，真实`.env`加入`.gitignore`。

## 11. Demo部署资源

| 组件 | Demo配置 | 数量 |
|---|---:|---:|
| Flink JobManager | 1 CPU / 2 GB | 1 |
| Flink TaskManager | 2 CPU / 4 GB，2 Slot | 2 |
| TB Adapter | 1 CPU / 1 GB | 1 |
| Telemetry Simulator | 1 CPU / 512 MB | 1 |
| MinIO | 1 CPU / 2 GB | 1，可复用现有对象存储 |

初始Flink并行度设为4，Kafka标准遥测Topic设6个分区。正式容量需根据消息大小、窗口状态和真实吞吐重新压测。

## 12. 工程目录

```text
tb-flink-realtime-demo/
├── pom.xml
├── README.md
├── .env.example
├── schemas/
│   ├── telemetry-event.schema.json
│   ├── metric-result.schema.json
│   └── alarm-candidate.schema.json
├── docs/
│   ├── thingsboard-rule-chain-setup.md
│   ├── demo-runbook.md
│   └── acceptance-report-template.md
├── deploy/
│   ├── docker-compose.demo.yml
│   ├── flink-conf.yaml
│   └── prometheus.yml
├── scripts/
│   ├── create-topics.sh
│   ├── submit-job.sh
│   └── smoke-test.sh
├── flink-job/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/example/bridge/realtime/
│       │   ├── BridgeRealtimeJob.java
│       │   ├── config/JobConfig.java
│       │   ├── model/TelemetryEvent.java
│       │   ├── model/MetricResult.java
│       │   ├── model/AlarmCandidate.java
│       │   ├── serde/TelemetryEventDeserializer.java
│       │   ├── process/DataQualityFunction.java
│       │   ├── process/WindowMetricFunction.java
│       │   └── process/SustainedAlarmFunction.java
│       └── test/java/com/example/bridge/realtime/
│           ├── TelemetryEventDeserializerTest.java
│           ├── WindowMetricFunctionTest.java
│           └── SustainedAlarmFunctionTest.java
├── tb-adapter/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/example/bridge/adapter/
│       │   ├── TbAdapterApplication.java
│       │   ├── KafkaResultConsumer.java
│       │   ├── GatewayTelemetryPublisher.java
│       │   └── IdempotencyStore.java
│       └── test/java/com/example/bridge/adapter/
│           ├── GatewayPayloadMapperTest.java
│           └── KafkaResultConsumerIT.java
└── telemetry-simulator/
    ├── pom.xml
    └── src/main/java/com/example/bridge/simulator/
        └── TelemetrySimulator.java
```

## 13. 测试策略

| 层级 | 工具 | 验证内容 |
|---|---|---|
| 单元测试 | JUnit 5 | 解析、窗口公式、状态机、Payload映射 |
| Flink算子测试 | Flink Test Harness | Watermark、Timer、状态恢复、迟到数据 |
| 集成测试 | Testcontainers Kafka | Kafka输入、Flink输出、消费组恢复 |
| 接口测试 | Mock MQTT Broker | Gateway Payload、QoS、重试和批量发送 |
| 端到端测试 | 测试TB环境 | 遥测→计算→回写→Dashboard→告警 |
| 性能测试 | Simulator | 1,000/5,000/10,000条每秒阶梯压测 |
| 故障测试 | Docker/K8s | 重启TaskManager、暂停TB、Kafka短暂不可用 |

---

## 14. 实施任务清单

### Task 1: 建立工程骨架、数据契约和Kafka Topic

**Files:**
- Create: `pom.xml`
- Create: `.env.example`
- Create: `schemas/telemetry-event.schema.json`
- Create: `schemas/metric-result.schema.json`
- Create: `schemas/alarm-candidate.schema.json`
- Create: `scripts/create-topics.sh`
- Create: `flink-job/pom.xml`、`tb-adapter/pom.xml`、`telemetry-simulator/pom.xml`（骨架）
- Test: `schemas/fixtures/*.json`
- Test: `flink-job/src/test/java/com/example/bridge/contract/SchemaContractTest.java`

**Interfaces:**
- Consumes: 现有Kafka Broker地址和认证方式。
- Produces: 三个稳定JSON Schema和五个业务Topic，供后续所有任务使用。

- [ ] **Step 1: 创建Maven多模块工程**

本步骤同时创建父POM与三个子模块的`pom.xml`骨架（多模块构建要求模块POM必须存在）。Task 3、7、8 中标注为 Create 的模块POM，实际是在此骨架上补充各自依赖。

```xml
<modules>
  <module>flink-job</module>
  <module>tb-adapter</module>
  <module>telemetry-simulator</module>
</modules>
```

- [ ] **Step 2: 锁定并验证依赖版本与关键API可用性**

技术栈中的 `Flink 1.20.5`、`flink-connector-kafka 3.4.0-1.20` 为待核实版本号，必须在写任何业务代码之前验真，避免推进到 Task 3、4、6 才发现需要整体换版本。

Run:

```bash
mvn -q dependency:get -Dartifact=org.apache.flink:flink-streaming-java:1.20.5
mvn -q dependency:get -Dartifact=org.apache.flink:flink-connector-kafka:3.4.0-1.20
mvn -q -pl flink-job test-compile
```

Expected: 两个依赖均能解析；若解析失败，改用该 minor 线上真实存在的最新补丁版本并同步更新本文技术栈章节。

同时用一个一次性编译探针确认以下 API 在锁定版本上存在，结果决定 Task 4 与 Task 6 采用新写法还是弃用写法：

- `TumblingEventTimeWindows.of(java.time.Duration)`
- `SlidingEventTimeWindows.of(java.time.Duration, java.time.Duration)`
- `org.apache.flink.core.execution.CheckpointingMode`
- `CheckpointConfig.setCheckpointingConsistencyMode(...)`

版本一经确认，全部写入父POM的`<dependencyManagement>`，子模块不得各自声明版本号。

- [ ] **Step 3: 写入输入消息Schema并准备一条合法、一条非法Fixture**

```json
{
  "required": ["schemaVersion", "eventId", "bridgeId", "sensorId", "metricCode", "eventTime", "value"],
  "properties": {
    "eventTime": {"type": "integer", "minimum": 1},
    "value": {"type": "number"},
    "qualityCode": {"type": "integer", "minimum": 0}
  }
}
```

- [ ] **Step 4: 运行Schema校验并确认非法Fixture失败**

Run: `mvn -q -pl flink-job test -Dtest=SchemaContractTest`

Expected: 合法Fixture通过，缺少`sensorId`的Fixture失败。

- [ ] **Step 5: 创建Kafka Topic脚本并在测试环境执行**

```bash
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --create --if-not-exists --topic bridge.telemetry.standard.v1 --partitions 6 --replication-factor "$KAFKA_REPLICATION_FACTOR"
```

- [ ] **Step 6: 提交契约和工程骨架**

```bash
git add pom.xml .env.example schemas scripts
git commit -m "chore: bootstrap bridge realtime demo contracts"
```

### Task 2: 配置ThingsBoard出站规则链

**Files:**
- Create: `docs/thingsboard-rule-chain-setup.md`
- Create: `schemas/fixtures/thingsboard-input.json`
- Test: `scripts/smoke-test.sh`

**Interfaces:**
- Consumes: ThingsBoard设备遥测和实体元数据。
- Produces: 符合`TelemetryEvent`契约的Kafka消息。

- [ ] **Step 1: 在测试租户复制现有根规则链**

复制为`Bridge-Flink-Demo-RuleChain`，不得直接修改生产根规则链。

- [ ] **Step 2: 在复制分支入口增加回写过滤节点（防自激循环）**

`tb-adapter` 经 `v1/gateway/telemetry` 回写的指标会重新进入本规则链，若不过滤将再次被复制进 `bridge.telemetry.standard.v1`，形成「Flink 计算 → 回写 TB → 再进 Flink」的自激循环，短时间内即可打满 Kafka 与 Flink。

复制分支的**第一个节点**必须是 Filter Script，且位于 Transform Script 上游：

```javascript
// 仅放行原始遥测；任何携带 rt_ 前缀字段的消息一律不外发
var keys = Object.keys(msg);
for (var i = 0; i < keys.length; i++) {
    if (keys[i].indexOf('rt_') === 0) {
        return false;
    }
}
return true;
```

约束：回写字段命名**必须**统一使用 `rt_` 前缀（含 `rt_alarm_active`、`rt_alarm_code`、`rt_alarm_level`），该前缀是防环机制的唯一依据，新增回写字段不得绕开此约定。

- [ ] **Step 3: 增加元数据补充与Transform Script节点**

```javascript
var out = {
  schemaVersion: '1.0',
  eventId: metadata.bridgeId + '-' + metadata.sensorId + '-' + metadata.ts + '-' + metadata.sequence,
  tenantId: metadata.tenantId,
  bridgeId: metadata.bridgeId,
  componentId: metadata.componentId,
  deviceId: metadata.deviceId,
  deviceName: metadata.deviceName,
  sensorId: metadata.sensorId,
  sensorType: metadata.sensorType,
  metricCode: metadata.metricCode,
  eventTime: Number(metadata.ts),
  sequence: Number(metadata.sequence),
  sampleRate: Number(metadata.sampleRate || 1),
  value: Number(msg.value),
  unit: metadata.unit,
  qualityCode: 0,
  highLimit: Number(metadata.highLimit),
  recoveryLimit: Number(metadata.recoveryLimit)
};
return {msg: out, metadata: metadata, msgType: msgType};
```

- [ ] **Step 4: 增加Kafka External Node**

Topic设为`bridge.telemetry.standard.v1`，Key模板设为`${bridgeId}:${sensorId}`，发送失败进入独立Failure分支并记录规则链错误，不连接回原有存储分支。

- [ ] **Step 5: 上报一条测试遥测并检查Kafka消息，同时验证回写不成环**

Run: `bash scripts/smoke-test.sh tb-to-kafka`

Expected: 30秒内收到1条符合Schema的消息，原ThingsBoard时序曲线仍正常更新。

补充断言（防环回归）：向同一设备写入一条仅含 `rt_` 前缀字段的遥测（模拟 `tb-adapter` 回写），60秒内 `bridge.telemetry.standard.v1` **不得**新增任何消息。该断言失败即代表存在自激循环，必须先修复过滤节点再继续后续任务。

- [ ] **Step 6: 提交配置文档**

```bash
git add docs/thingsboard-rule-chain-setup.md schemas/fixtures scripts/smoke-test.sh
git commit -m "docs: define ThingsBoard telemetry export flow"
```

### Task 3: 实现Flink输入、事件时间和数据质量处理

**Files:**
- Create: `flink-job/pom.xml`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/BridgeRealtimeJob.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/model/TelemetryEvent.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/serde/TelemetryEventDeserializer.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/process/DataQualityFunction.java`
- Test: `flink-job/src/test/java/com/example/bridge/realtime/TelemetryEventDeserializerTest.java`

**Interfaces:**
- Consumes: `bridge.telemetry.standard.v1` JSON消息。
- Produces: `DataStream<TelemetryEvent>`和DLQ侧输出流。

- [ ] **Step 1: 写反序列化失败测试**

```java
@Test
void rejectsEventWithoutSensorId() {
    assertThrows(InvalidTelemetryException.class,
        () -> deserializer.deserialize("{\"eventTime\":1,\"value\":2.0}".getBytes(UTF_8)));
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl flink-job -Dtest=TelemetryEventDeserializerTest test`

Expected: FAIL，原因是反序列化器尚未实现。

- [ ] **Step 3: 实现KafkaSource和Watermark**

```java
WatermarkStrategy<TelemetryEvent> watermark = WatermarkStrategy
    .<TelemetryEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
    .withTimestampAssigner((event, previous) -> event.eventTime())
    .withIdleness(Duration.ofSeconds(60));
```

- [ ] **Step 4: 实现字段校验、重复序号和非法数值质量码**

`DataQualityFunction`按`sensorId`保存最近`sequence`和`eventTime`，重复消息写DLQ，`NaN/Infinity`标记`qualityCode=3`。

- [ ] **Step 5: 运行单元测试和格式检查**

Run: `mvn -pl flink-job test`

Expected: 全部PASS。

- [ ] **Step 6: 提交输入链路**

```bash
git add flink-job
git commit -m "feat: add Flink telemetry ingestion and quality checks"
```

### Task 4: 实现10秒窗口和60秒趋势指标

**Files:**
- Create: `flink-job/src/main/java/com/example/bridge/realtime/model/MetricResult.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/process/WindowMetricFunction.java`
- Test: `flink-job/src/test/java/com/example/bridge/realtime/WindowMetricFunctionTest.java`

**Interfaces:**
- Consumes: 质量检查后的`TelemetryEvent`。
- Produces: `MetricResult`，包含10秒指标和60秒趋势指标。

- [ ] **Step 1: 写确定性窗口公式测试**

计算器签名固定为 `calculate(List<Double> values, int sampleRate, int windowSeconds)`，完整率严格按 §7.2 的 `min(1, actualCount / (sampleRate × windowSeconds))` 计算，测试断言不得与该公式冲突。

```java
@Test
void calculatesRmsAndPeakToPeak() {
    // 1Hz × 10s 窗口 = 期望10点，实际10点 → 完整率 1.0
    List<Double> values = List.of(3.0, 4.0, 3.0, 4.0, 3.0, 4.0, 3.0, 4.0, 3.0, 4.0);
    MetricResult result = calculator.calculate(values, 1, 10);
    // RMS = sqrt((9+16)/2) = sqrt(12.5)
    assertEquals(3.5355, result.metrics().get("rt_rms_10s"), 0.0001);
    assertEquals(1.0, result.metrics().get("rt_peak_to_peak_10s"), 0.0001);
    assertEquals(1.0, result.metrics().get("rt_completeness_10s"), 0.0001);
    assertEquals(0, result.qualityCode());
}

@Test
void marksIncompleteWindowWithQualityCodeTwo() {
    // 1Hz × 10s 窗口 = 期望10点，实际2点 → 完整率 0.2，低于0.8阈值
    MetricResult result = calculator.calculate(List.of(3.0, 4.0), 1, 10);
    assertEquals(0.2, result.metrics().get("rt_completeness_10s"), 0.0001);
    assertEquals(2, result.qualityCode());
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl flink-job -Dtest=WindowMetricFunctionTest test`

Expected: FAIL，原因是计算器尚未实现。

- [ ] **Step 3: 实现增量聚合器**

聚合状态固定保存`count/sum/sumSquares/min/max/first/last`，禁止在窗口状态中保存全部原始点。

- [ ] **Step 4: 实现10秒滚动窗口和60秒滑动窗口**

`org.apache.flink.streaming.api.windowing.time.Time` 在 Flink 1.20 已弃用（2.0 移除），窗口长度一律使用 `java.time.Duration`：

```java
stream
  .keyBy(e -> e.bridgeId() + ":" + e.sensorId() + ":" + e.metricCode())
  .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
  .aggregate(new MetricAccumulator(), new WindowMetricFunction());

stream
  .keyBy(e -> e.bridgeId() + ":" + e.sensorId() + ":" + e.metricCode())
  .window(SlidingEventTimeWindows.of(Duration.ofSeconds(60), Duration.ofSeconds(10)))
  .aggregate(new MetricAccumulator(), new TrendMetricFunction());
```

注意 60 秒滑动窗口每 10 秒触发一次，每条数据同时属于 6 个窗口，窗口状态约为滚动窗口的 6 倍，压测时需单独记录该部分状态规模。

- [ ] **Step 5: 运行测试并使用Fixture验证结果**

Run: `mvn -pl flink-job test`

Expected: RMS、峰峰值、完整率和窗口边界测试全部PASS。

- [ ] **Step 6: 提交指标计算**

```bash
git add flink-job
git commit -m "feat: compute bridge realtime window metrics"
```

### Task 5: 实现持续超限告警状态机

**Files:**
- Create: `flink-job/src/main/java/com/example/bridge/realtime/model/AlarmCandidate.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/process/SustainedAlarmFunction.java`
- Test: `flink-job/src/test/java/com/example/bridge/realtime/SustainedAlarmFunctionTest.java`

**Interfaces:**
- Consumes: 有效`TelemetryEvent`和阈值字段。
- Produces: `ACTIVE`或`CLEAR`类型`AlarmCandidate`。

- [ ] **Step 1: 写30秒触发和60秒恢复测试**

状态机使用事件时间 Timer，而 `processElement` **不会**推进水位线。测试必须显式调用 `processWatermark` 才能触发定时器，否则实现正确测试也永远为红。同时必须断言未到时限时不产生事件，覆盖边界条件。

```java
@Test
void activatesAfterThirtySecondsAndClearsAfterSixtySeconds() throws Exception {
    // 超限：NORMAL → PENDING，注册 t+30s 事件时间定时器
    harness.processElement(new StreamRecord<>(event(0, 0.09), 0L));

    // 边界：水位线未到30秒，不得产生ACTIVE
    harness.processWatermark(29_999L);
    assertTrue(harness.extractOutputValues().isEmpty());

    // 水位线推进到30秒，定时器触发：PENDING → ACTIVE
    harness.processElement(new StreamRecord<>(event(30_000, 0.09), 30_000L));
    harness.processWatermark(30_000L);
    assertEquals("ACTIVE", harness.extractOutputValues().get(0).status());

    // 回落至恢复阈值以下：ACTIVE → RECOVERING，注册 t+60s 定时器
    harness.processElement(new StreamRecord<>(event(31_000, 0.05), 31_000L));

    // 边界：水位线未到60秒，不得产生CLEAR
    harness.processWatermark(90_999L);
    assertEquals(1, harness.extractOutputValues().size());

    // 水位线推进到91秒，定时器触发：RECOVERING → NORMAL 并发出CLEAR
    harness.processElement(new StreamRecord<>(event(91_000, 0.05), 91_000L));
    harness.processWatermark(91_000L);
    assertEquals("CLEAR", harness.extractOutputValues().get(1).status());
}
```

阈值取自事件字段：`highLimit=0.08`、`recoveryLimit=0.06`，故 `0.09` 触发超限、`0.05` 触发恢复。

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl flink-job -Dtest=SustainedAlarmFunctionTest test`

Expected: FAIL，状态机尚未实现。

- [ ] **Step 3: 使用KeyedProcessFunction、ValueState和事件时间Timer实现状态机**

状态枚举固定为`NORMAL/PENDING/ACTIVE/RECOVERING`，Timer时间存入状态并在取消时显式删除。

- [ ] **Step 4: 增加质量码保护测试**

`qualityCode != 0`的消息不得从`NORMAL`进入`PENDING`。

- [ ] **Step 5: 运行全部Flink测试**

Run: `mvn -pl flink-job test`

Expected: 全部PASS。

- [ ] **Step 6: 提交告警计算**

```bash
git add flink-job
git commit -m "feat: add sustained threshold alarm state machine"
```

### Task 6: 实现Kafka结果输出、Checkpoint和DLQ

**Files:**
- Modify: `flink-job/src/main/java/com/example/bridge/realtime/BridgeRealtimeJob.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/serde/MetricResultSerializer.java`
- Create: `flink-job/src/main/java/com/example/bridge/realtime/serde/AlarmCandidateSerializer.java`
- Create: `deploy/flink-conf.yaml`
- Test: `flink-job/src/test/java/com/example/bridge/realtime/KafkaPipelineIT.java`

**Interfaces:**
- Consumes: `MetricResult`、`AlarmCandidate`和DLQ侧输出。
- Produces: 三个Kafka结果Topic和可恢复Checkpoint。

- [ ] **Step 1: 使用Testcontainers编写端到端Kafka失败测试**

发送10条输入消息，期望收到1条10秒窗口结果和1条ACTIVE告警。

- [ ] **Step 2: 运行集成测试确认失败**

Run: `mvn -pl flink-job -Dtest=KafkaPipelineIT verify`

Expected: FAIL，结果Sink尚未配置。

- [ ] **Step 3: 配置KafkaSink投递语义**

按9.1的结论采用`AT_LEAST_ONCE`，重复由Adapter按`resultId`幂等消除：

```java
KafkaSink<MetricResult> metricSink = KafkaSink.<MetricResult>builder()
    .setBootstrapServers(config.kafkaBootstrapServers())
    .setRecordSerializer(new MetricResultSerializer(config.metricTopic()))
    .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    .build();
```

仅当业务明确要求端到端精确一次、且已按9.1放宽延迟目标时，才改为下列配置。三个Sink的前缀必须互不相同（`bridge-metric-`、`bridge-alarm-`、`bridge-dlq-`）：

```java
KafkaSink<MetricResult> metricSink = KafkaSink.<MetricResult>builder()
    .setBootstrapServers(config.kafkaBootstrapServers())
    .setRecordSerializer(new MetricResultSerializer(config.metricTopic()))
    .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
    .setTransactionalIdPrefix("bridge-metric-")
    // 必须显式设置：Flink默认1小时 > Broker默认transaction.max.timeout.ms(15分钟)，否则启动即失败
    .setProperty("transaction.timeout.ms", "600000")
    .build();
```

- [ ] **Step 4: 配置Checkpoint**

`enableCheckpointing(long, CheckpointingMode)` 与 `org.apache.flink.streaming.api.CheckpointingMode` 在 Flink 1.20 已弃用（2.0 移除），改用 `CheckpointConfig` 与 `org.apache.flink.core.execution.CheckpointingMode`：

```java
import org.apache.flink.core.execution.CheckpointingMode;

env.enableCheckpointing(30_000);
CheckpointConfig checkpointConfig = env.getCheckpointConfig();
checkpointConfig.setCheckpointingConsistencyMode(CheckpointingMode.EXACTLY_ONCE);
checkpointConfig.setCheckpointTimeout(300_000);
checkpointConfig.setMaxConcurrentCheckpoints(1);
```

注意：此处的 `EXACTLY_ONCE` 是 **Flink 内部状态一致性**语义，与 Step 3 的 Kafka **Sink 投递**语义是两件独立的事。内部状态保持 exactly-once，Sink 投递按 9.1 采用 at-least-once，两者不冲突。

`setCheckpointingConsistencyMode` 为 1.20 新增 API，若锁定版本上不存在，以 Task 1 Step 2 的编译验证结果为准回退到弃用写法。

- [ ] **Step 5: 运行集成测试**

Run: `mvn -pl flink-job verify`

Expected: 输入、指标、告警和DLQ链路全部PASS。

- [ ] **Step 6: 提交输出和恢复配置**

```bash
git add flink-job deploy/flink-conf.yaml
git commit -m "feat: publish realtime results with checkpoint recovery"
```

### Task 7: 实现ThingsBoard结果回写Adapter

**Files:**
- Create: `tb-adapter/pom.xml`
- Create: `tb-adapter/src/main/java/com/example/bridge/adapter/TbAdapterApplication.java`
- Create: `tb-adapter/src/main/java/com/example/bridge/adapter/KafkaResultConsumer.java`
- Create: `tb-adapter/src/main/java/com/example/bridge/adapter/GatewayTelemetryPublisher.java`
- Create: `tb-adapter/src/main/java/com/example/bridge/adapter/IdempotencyStore.java`
- Test: `tb-adapter/src/test/java/com/example/bridge/adapter/GatewayPayloadMapperTest.java`
- Test: `tb-adapter/src/test/java/com/example/bridge/adapter/KafkaResultConsumerIT.java`

**Interfaces:**
- Consumes: 指标和候选告警Topic。
- Produces: ThingsBoard Gateway MQTT批量遥测Payload。

- [ ] **Step 1: 写Gateway Payload映射测试**

```java
@Test
void mapsMetricResultToTimestampedGatewayTelemetry() {
    String payload = mapper.toGatewayPayload(metricResult());
    assertThat(payload).contains("BR001-ACC001", "rt_rms_10s", "1787625610000");
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl tb-adapter test`

Expected: FAIL，映射器尚未实现。

- [ ] **Step 3: 实现批量聚合和MQTT发布**

固定规则：最多100条或等待200毫秒即发布到`v1/gateway/telemetry`，QoS=1。

- [ ] **Step 4: 实现幂等和重试**

`IdempotencyStore.markIfAbsent(String id, Instant expiresAt)`返回`true`才允许发布；发布失败不提交Kafka Offset。

- [ ] **Step 5: 使用Mock MQTT Broker运行集成测试**

Run: `mvn -pl tb-adapter verify`

Expected: 重复`resultId`只发布一次；MQTT恢复后消息成功重试。

- [ ] **Step 6: 提交Adapter**

```bash
git add tb-adapter
git commit -m "feat: write Flink results back through TB gateway MQTT"
```

### Task 8: 实现遥测模拟器和端到端演示脚本

**Files:**
- Create: `telemetry-simulator/pom.xml`
- Create: `telemetry-simulator/src/main/java/com/example/bridge/simulator/TelemetrySimulator.java`
- Create: `scripts/submit-job.sh`
- Create: `scripts/smoke-test.sh`
- Create: `docs/demo-runbook.md`
- Test: `telemetry-simulator/src/test/java/com/example/bridge/simulator/ScenarioGeneratorTest.java`

**Interfaces:**
- Consumes: `NORMAL/OUT_OF_ORDER/MISSING/SUSTAINED_HIGH`场景参数。
- Produces: 可重复的标准遥测测试流。

- [ ] **Step 1: 写固定随机种子的场景测试**

```java
@Test
void sustainedHighScenarioExceedsLimitForThirtySeconds() {
    List<TelemetryEvent> events = generator.generate("SUSTAINED_HIGH", 42L);
    assertTrue(events.stream().filter(e -> e.value() > e.highLimit()).count() >= 30);
}
```

- [ ] **Step 2: 运行测试确认失败**

Run: `mvn -pl telemetry-simulator test`

Expected: FAIL，模拟器尚未实现。

- [ ] **Step 3: 实现场景和速率参数**

```text
--scenario NORMAL|OUT_OF_ORDER|MISSING|SUSTAINED_HIGH
--rate 1000
--duration 300
--sensor-count 100
--seed 42
```

- [ ] **Step 4: 编写一键提交和烟雾测试脚本**

Run: `bash scripts/smoke-test.sh end-to-end`

Expected: Kafka收到输入和指标结果；ThingsBoard设备出现`rt_rms_10s`；持续超限场景产生ACTIVE告警。

- [ ] **Step 5: 提交模拟器和演示手册**

```bash
git add telemetry-simulator scripts docs/demo-runbook.md
git commit -m "test: add deterministic telemetry demo scenarios"
```

### Task 9: 容器化、可观测性和故障恢复验证

**Files:**
- Create: `deploy/docker-compose.demo.yml`
- Create: `deploy/prometheus.yml`
- Create: `docs/acceptance-report-template.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: 已构建Flink Job JAR和Adapter镜像。
- Produces: 可重复部署、监控和验收的Demo环境。

- [ ] **Step 1: 构建全部模块**

Run: `mvn clean verify`

Expected: 所有单元和集成测试PASS，生成Flink Job JAR及Adapter镜像。

- [ ] **Step 2: 启动Demo组件并提交Flink Job**

Run: `docker compose -f deploy/docker-compose.demo.yml up -d && bash scripts/submit-job.sh`

Expected: JobManager、2个TaskManager、Adapter、MinIO和Prometheus健康。

- [ ] **Step 3: 执行阶梯压测**

按16.2的三档口径分别执行，结果分别记录：

- **A档**：模拟器直写Kafka，依次以1,000、5,000、10,000条/秒运行10分钟、10分钟、30分钟，记录吞吐、反压、Checkpoint时长和状态规模；
- **B档**：经ThingsBoard真实链路，100测点×1Hz运行30分钟，记录`eventTime`到TB可见的P50/P95/P99延迟，同时对比原有存储链路在加压前后的写入延迟与成功率；
- **C档**：对TB复制分支阶梯加压直至原有存储链路出现劣化，记录劣化拐点作为安全上限。

A档延迟数据不得用于B档的P95结论。

- [ ] **Step 4: 执行故障恢复测试**

重启一个TaskManager，暂停TB Adapter 2分钟后恢复，验证Flink从Checkpoint恢复、Kafka积压被消费、回写结果不重复。

- [ ] **Step 5: 完成验收报告**

报告必须包含测试配置、消息大小、吞吐、P50/P95/P99延迟、Checkpoint成功率、重复率、丢失率和问题清单。

- [ ] **Step 6: 提交部署与验收资料**

```bash
git add deploy README.md docs/acceptance-report-template.md
git commit -m "ops: package demo deployment and acceptance checks"
```

## 15. 十个工作日实施排期

| 日期 | 工作内容 | 交付物 |
|---:|---|---|
| 第1天 | 环境摸底、Kafka账号、Topic、TB测试租户 | 环境检查表、Topic |
| 第2天 | 数据契约、TB出站规则链 | 标准遥测进入Kafka |
| 第3天 | Flink工程、KafkaSource、Watermark、质量校验 | 清洗流和DLQ |
| 第4天 | 10秒窗口和60秒趋势指标 | 指标Topic |
| 第5天 | 持续超限状态机、Checkpoint、恢复 | 告警Topic |
| 第6天 | TB Adapter、MQTT Gateway回写 | 指标回写TB |
| 第7天 | TB告警规则和Dashboard | 可视化闭环 |
| 第8天 | 模拟器、自动化测试、端到端联调 | 一键演示脚本 |
| 第9天 | 10,000条/秒压测、故障恢复 | 压测和恢复记录 |
| 第10天 | 问题修复、演示、验收和文档移交 | Demo包、验收报告 |

建议角色投入：

| 角色 | 投入 |
|---|---:|
| Flink后端工程师 | 1人，全程 |
| ThingsBoard工程师 | 1人，约3人日 |
| 测试/运维工程师 | 1人，约3人日 |
| 桥梁指标业务专家 | 1人，约1人日 |

## 16. 验收标准

### 16.1 功能验收

- [ ] 真实ThingsBoard遥测能够进入独立Kafka Topic；
- [ ] 原有ThingsBoard存储、Dashboard和告警不受影响；
- [ ] Flink能够输出10秒和60秒指标；
- [ ] 乱序5秒以内的数据进入正确事件时间窗口；
- [ ] 非法和严重迟到数据进入DLQ；
- [ ] 连续30秒超限只生成一次ACTIVE事件；
- [ ] 连续60秒恢复只生成一次CLEAR事件；
- [ ] 计算指标能够回写原ThingsBoard设备；
- [ ] 回写的`rt_`前缀指标不再进入`bridge.telemetry.standard.v1`，链路无自激循环；
- [ ] ThingsBoard能够展示指标并创建、清除告警；
- [ ] Kafka消息回放后结果不重复。

### 16.2 性能验收

性能验收分为两档，测量口径必须分别记录，禁止用A档的吞吐去论证B档的延迟。

**A档 · Flink子系统容量摸底（模拟器直写Kafka，绕过ThingsBoard）**

- [ ] 10,000条/秒持续30分钟无消息丢失；
- [ ] Checkpoint连续成功率100%；
- [ ] 无持续反压；
- [ ] 单TaskManager重启后5分钟内恢复正常处理；
- [ ] 记录消息大小、分区数、并行度、窗口状态规模（含60秒滑动窗口6倍状态）。

该档不代表Demo业务规模，仅用于为生产容量规划提供基线。

**B档 · 真实链路端到端验收（经ThingsBoard规则链，100测点×1Hz≈100条/秒）**

- [ ] 端到端P95延迟不超过5秒，测量口径为**设备`eventTime` → 指标在ThingsBoard可见**的时间差；
- [ ] 原有存储链路的写入延迟与成功率不因新增复制分支而下降；
- [ ] ThingsBoard暂停2分钟后恢复，积压结果能够自动补发；
- [ ] 指标和告警业务重复率为0。

**C档 · ThingsBoard复制分支承压上限（单独摸底）**

- [ ] 对TB规则链做阶梯加压，找出复制分支不影响原有存储链路的安全速率上限并记录；
- [ ] 该上限即为本方案在当前TB部署下可支撑的真实业务规模，须写入验收报告。

### 16.3 演示脚本

1. 在ThingsBoard查看测试测点原始曲线；
2. 展示Kafka标准遥测Topic；
3. 展示Flink Dashboard、吞吐、Checkpoint和无反压状态；
4. 在ThingsBoard展示`rt_avg_10s`和`rt_rms_10s`；
5. 启动持续超限场景，30秒后展示ACTIVE告警；
6. 恢复正常值，60秒后展示告警清除；
7. 重启TaskManager，展示自动恢复；
8. 暂停Adapter后恢复，展示Kafka积压和结果补发。

## 17. 风险与控制措施

| 风险 | 影响 | 控制措施 |
|---|---|---|
| TB出站消息缺少测点元数据 | Flink无法分组 | Rule Chain补充并在入口做Schema校验 |
| Kafka External Node影响原规则链 | 设备存储受阻 | 使用并行Failure分支，先在复制规则链验证 |
| 设备时间漂移 | 窗口结果错误 | Watermark、时钟质量码、设备对时监控 |
| 回写形成消息循环 | 指标再次进入Flink | Task 2 Step 2 的Filter Script节点过滤`rt_`前缀，Step 5冒烟测试做防环断言，16.1列为功能验收项 |
| MQTT回写重复 | Dashboard或告警重复 | `resultId/alarmEventId`幂等、TB同时间戳Key覆盖 |
| Checkpoint存储不可用 | 无法恢复 | MinIO高可用或复用现有S3兼容对象存储 |
| Demo压测代表性不足 | 无法指导生产 | 固定记录消息大小、分区数、资源和状态规模 |
| 高频波形压垮主链路 | TB和Flink反压 | 高频波形后续采用边缘分帧并绕过TB规则链 |
| 锁定的Flink/Connector版本不存在或API不兼容 | Task 3～6全部返工 | Task 1 Step 2 在写业务代码前完成版本解析与API编译探针 |
| 误用EXACTLY_ONCE导致延迟不达标 | P95远超5秒且Job可能启动失败 | 结果Sink固定AT_LEAST_ONCE+业务幂等；如需事务须同步放宽延迟目标并设置transaction.timeout.ms |

## 18. 后续演进

Demo通过后按以下顺序演进：

1. 将阈值从消息字段迁移到动态配置Topic和Broadcast State；
2. 增加温度补偿、跨测点一致性和构件级指标；
3. 建设高频波形分帧通道及FFT/PSD独立算法服务；
4. 增加长期指标库和对象存储；
5. 在真实峰值流量下重新确定Kafka分区和Flink并行度；
6. 建设规则版本、算法版本、灰度发布和历史重算能力；
7. 最后再评估哪些复杂规则可从ThingsBoard迁移到Flink。

## 19. 参考资料

- [Apache Flink 1.20 Documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/)
- [ThingsBoard Kafka Rule Node](https://thingsboard.io/docs/pe/reference/rule-engine/nodes/external/kafka/)
- [ThingsBoard Kafka Integration](https://thingsboard.io/docs/pe/user-guide/integrations/kafka/)
- [ThingsBoard Gateway Telemetry API](https://thingsboard.io/docs/pe/reference/gateway-api/telemetry/)
- [ThingsBoard Message Queue Architecture](https://thingsboard.io/docs/pe/reference/architecture/queue/)
