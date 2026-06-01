# flink-dynamic-cep-cdc 模块功能说明

<p align="center">
  <b>实时内容风控中台</b> — AI 推理结果 x 动态风控规则引擎 x 多路异构存储分发
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Flink-1.17.1-blue?logo=apacheflink" alt="Flink">
  <img src="https://img.shields.io/badge/Java-8-orange" alt="Java 8">
  <img src="https://img.shields.io/badge/Modules-自包含_(28_类内迁)-brightgreen" alt="Self-contained">
  <img src="https://img.shields.io/badge/CEP-NFA_Engine-purple" alt="NFA Engine">
</p>

---

## 1. 模块定位

本模块是项目的**独立业务应用模块**，已将动态 CEP 核心运行时中实际使用的 28 个类内迁至本模块，**零外部模块依赖**，基于 Flink CEP 官方 NFA 引擎实现运行时可热更新规则的动态模式匹配。

```mermaid
graph TB
    subgraph CDC["flink-dynamic-cep-cdc（自包含模块）"]
        BIZ["cdc/ 业务层<br/>━━━━━━━━━━<br/>ResultRuleEvaluator<br/>DynamicRuleEvaluator<br/>CepProcessor<br/>Source / Sink 工厂"]
        MIG["dynamic/ + configuration/ + nfa/<br/>━━━━━━━━━━━━━━━━━━━━<br/>◀ 28 个类迁移自 runtime<br/>CepJsonUtils / ConditionSpec<br/>GraphSpec / NodeSpec<br/>SharedBuffer（增强版）"]
    end

    SDK["Flink CEP 1.17.1 SDK<br/>━━━━━━━━━━━━━━━<br/>NFACompiler / NFA<br/>Pattern / IterativeCondition"]
    INFRA["Flink 基础设施<br/>━━━━━━━━━━<br/>RocksDB State<br/>Checkpoint / Kafka / JDBC"]

    BIZ --> MIG --> SDK --> INFRA
```

> **架构变更**：原 `flink-dynamic-cep-runtime` 模块已移除。所有迁移类包路径不变（`org.apache.flink.cep.dynamic.*` / `org.apache.flink.cep.configuration.*` / `org.apache.flink.cep.nfa.*`），零代码修改。

---

## 2. 数据流拓扑

```mermaid
graph LR
    subgraph Source["<b>数据接入</b>"]
        A["<img src='https://img.shields.io/badge/Kafka-AI_推理结果-red'>"]
        B["<img src='https://img.shields.io/badge/MySQL_CDC-风控规则表-teal'>"]
    end

    subgraph Engine["<b>规则引擎</b>"]
        C["keyBy<br/>videoId"]
        D["BroadcastStream<br/>规则广播"]
        E["DynamicRuleEvaluator<br/>━━━━━━━━━━━━━<br/>KeyedBroadcast<br/>ProcessFunction<br/>━━━━━━━━━━━━━<br/>Map&lt;ruleId, CepProcessor&gt;"]
    end

    subgraph Sink["<b>多路分发</b>"]
        F["Kafka<br/>命中事件总线"]
        G["Kafka<br/>ES 倒排更新"]
        H["ClickHouse<br/>OLAP 大屏"]
        I["HBase<br/>DWD 宽表"]
    end

    A --> C --> E
    B --> D --> E
    E -->|"<b>主流</b>"| F
    E -->|"<b>侧输出 1</b>"| G
    E -->|"<b>侧输出 2</b>"| H
    E -->|"<b>侧输出 3</b>"| I
```

> AI 推理 JSON 按 videoId 分区后与广播规则流 Connect，经 NFA 引擎逐条匹配，命中事件通过 **1 主流 + 3 路侧输出**分发至不同下游存储。

---

## 3. 核心功能

### 3.1 双源异构数据接入

| # | 数据源 | 类型 | 工厂类 | 说明 |
|:---:|---|---|---|---|
| 1 | AI 推理结果 | **Kafka Source** | `KafkaSourceFactory` | 消费 AI 异步推理集群返回的 JSON（涉黄/涉暴分数、语义标签） |
| 2 | 风控规则 | **MySQL CDC** | `MySqlCdcSourceFactory` | Debezium 监听 binlog，实时捕获 `aviator_rules` 表变更 |

### 3.2 动态规则引擎

核心算子 [`DynamicRuleEvaluator`](flink-dynamic-cep-cdc/src/main/java/org/apache/flink/cep/cdc/function/DynamicRuleEvaluator.java)，基于 `KeyedBroadcastProcessFunction` 实现双流 Connect。

**匹配链路（等价于 `CEP.pattern().process()` 底层逻辑）：**

```mermaid
sequenceDiagram
    participant JSON as JSON Pattern
    participant Utils as CepJsonUtils
    participant Spec as GraphSpec
    participant NFA as NFACompiler
    participant Engine as NFA Engine
    participant Event as 输入事件
    participant Result as 匹配结果

    JSON->>Utils: convertJSONStringToPattern()
    Utils->>Spec: 反序列化为 GraphSpec
    Spec->>Spec: NodeSpec / ConditionSpec 解析
    Spec->>NFA: toPattern() 构建 Pattern 对象
    NFA->>NFA: compileFactory() 编译 NFA
    NFA->>Engine: 创建 NFA 状态机
    Event->>Engine: NFA.process(event)
    Engine->>Engine: 遍历 SharedBuffer + NFAState
    Engine->>Result: Collection<Map<String, List>>
```

> **规则热更新**：风控平台修改 MySQL 规则 → CDC 秒级捕获 binlog → BroadcastStream 全量下发 → 动态创建/销毁 `CepProcessor`，**无需重启作业**。

> **多规则并发**：每条事件遍历 `Map<String, CepProcessor>` 中所有活跃规则，各规则拥有独立的 **NFA + SharedBuffer + AfterMatchSkipStrategy**。默认采用**短路匹配**策略（命中即停止，返回首个 ruleId）。

### 3.3 多路分发归档

算子通过 Side Output 实现"一路入、四路出"的胖瘦分离模式：

| 通道 | Tag ID | 流向 | Sink | 用途 |
|:---:|---|---|---|---|
| **主流** | — | Kafka | `KafkaSinkFactory` | 命中高危视频 → 事件总线 → 触发封禁/告警 |
| **侧输出 1** | `es-update-tags` | Kafka | `KafkaSinkFactory` | AI 标签 → Update ES 倒排索引 |
| **侧输出 2** | `clickhouse-olap-metrics` | ClickHouse | `JdbcSinkFactory` | 涉黄/涉暴分数、命中标记 → 大屏 OLAP |
| **侧输出 3** | `hbase-update-tags` | HBase | `HBaseAiTagsUpdateSink` | 全量标签逐字段追加至 DWD 明细宽表 |

---

## 4. 模块目录结构

```
flink-dynamic-cep-cdc/src/main/java/org/apache/flink/cep/
│
├── ResultRuleEvaluatorAndRouter.java          主入口，编排完整数据流拓扑
├── cdc/                                    【业务层】CDC 模块自有代码（11 个类）
│   ├── function/
│   │   ├── DynamicRuleEvaluator.java          双流 Connect 规则评估算子
│   │   ├── CepProcessor.java                  单规则 NFA 处理器
│   │   ├── RuntimeContextKeyedStateStore.java  KeyedStateStore 适配器
│   │   ├── PrefixedKeyedStateStore.java       规则状态隔离代理
│   │   └── SimpleCepTimerService.java         CEP TimerService 实现
│   ├── source/
│   │   ├── KafkaSourceFactory.java            Kafka String Source
│   │   └── MySqlCdcSourceFactory.java         MySQL CDC JSON Source
│   ├── sink/
│   │   ├── KafkaSinkFactory.java             Kafka String Sink
│   │   ├── JdbcSinkFactory.java              JDBC 批量 Sink (ClickHouse)
│   │   └── HBaseAiTagsUpdateSink.java         HBase 自定义 RichSink
│   └── utils/
│       ├── StreamEnvFactory.java             StreamExecutionEnvironment 统一配置
│       └── OutputTagFactory.java             OutputTag 工厂方法
│
├── configuration/                           【内迁 1 个】配置层
│   └── ObjectConfiguration.java
│
├── dynamic/                                 【内迁 26 个】动态 CEP 核心
│   ├── PatternWrapper.java
│   ├── condition/
│   │   ├── AviatorCondition.java
│   │   └── CustomArgsCondition.java
│   └── impl/json/
│       ├── deserializer/  (4)
│       │   ├── ConditionSpecStdDeserializer.java
│       │   ├── GraphSpecStdDeserializer.java
│       │   ├── NodeSpecStdDeserializer.java
│       │   └── TimeStdDeserializer.java
│       ├── spec/  (16)
│       │   ├── GraphSpec.java / NodeSpec.java / GroupNodeSpec.java
│       │   ├── ConditionSpec.java / ConditionType.java
│       │   ├── EdgeSpec.java / QuantifierSpec.java
│       │   ├── TimesSpec.java / WindowSpec.java
│       │   ├── AfterMatchSkipStrategySpec.java
│       │   ├── AviatorConditionSpec / ClassConditionSpec / CustomArgsConditionSpec
│       │   ├── SubTypeConditionSpec.java
│       │   └── RichComposite / RichAnd / RichOr / RichNotConditionSpec.java
│       └── util/
│           └── CepJsonUtils.java              JSON ↔ Pattern 双向转换
│
└── nfa/sharedbuffer/                        【内迁 1 个】NFA 共享缓冲
    └── SharedBuffer.java                      增强版（3 参构造 + 缓存统计 + releaseCacheStatisticsTimer）
```

> **迁移说明**：以上 `【内迁】` 标注的 28 个类从原 `flink-dynamic-cep-runtime` 模块完整复制，保持原有包结构和代码，**无需任何修改即可独立编译运行**。

---

## 5. 运行环境

| 配置项 | 值 | 可配置 |
|---|:---|:---:|
| **框架** | Apache Flink 1.17.1 | — |
| **外部依赖** | 仅 Maven 父 POM 统一管理（flink-cep / streaming-java / aviator 等） | — |
| **内迁运行时类** | 28 个（配置 + 条件 + 序列化 + Spec + SharedBuffer，零代码修改） | — |
| **状态后端** | RocksDB（增量） | `flink.state.backend` |
| **Checkpoint** | EXACTLY_ONCE / 10s 间隔 | `flink.checkpoint.*` |
| **重启策略** | FailureRate（5次 / 5min 窗口） | `flink.restart.*` |
| **默认并行度** | 4 | `flink.parallelism` |
| **配置文件** | `application.properties` | 全部参数外部化 |

---

## 6. 规则表与 CDC 数据格式

规则流通过 Flink CDC 监听 MySQL 规则表。当前运行时代码会从 CDC 的 `after` / `before` 字段中读取以下核心字段：

| 字段 | 是否必需 | 说明 |
|---|:---:|---|
| `rule_id` | 是 | 规则唯一标识，用作广播状态中的规则 Key |
| `rule_expression` | 是 | CEP GraphSpec JSON，经过 `CepJsonUtils` 转成 Flink CEP `Pattern`，再编译为 NFA |
| `status` | 是 | `ACTIVE` 表示加载或更新规则；非 ACTIVE 状态表示停用规则 |

### 6.1 MySQL 表结构

```sql
CREATE TABLE aviator_rules (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键',

    rule_id VARCHAR(128) NOT NULL COMMENT '业务规则ID，CDC后作为规则唯一标识',
    rule_name VARCHAR(255) DEFAULT NULL COMMENT '规则名称',

    rule_expression LONGTEXT NOT NULL COMMENT 'CEP GraphSpec JSON规则，包含nodes和edges',
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE' COMMENT '规则状态：ACTIVE / DISABLED',

    description VARCHAR(1024) DEFAULT NULL COMMENT '规则说明',
    version BIGINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '规则版本号',
    priority INT NOT NULL DEFAULT 100 COMMENT '规则优先级，当前代码暂未使用',

    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,

    PRIMARY KEY (id),
    UNIQUE KEY uk_rule_id (rule_id),
    KEY idx_status (status),
    KEY idx_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='动态CEP风控规则表';
```

### 6.2 时序规则 JSON 示例

下面示例表达一条时序规则：同一个 `videoId` 下，先出现 `porn_score >= 0.80` 的事件，再出现 `violence_score >= 0.80` 的事件，且两个事件需要在 10 秒内发生。

```json
{
  "nodes": [
    {
      "name": "porn_risk",
      "quantifier": {
        "consumingStrategy": "STRICT",
        "innerConsumingStrategy": "SKIP_TILL_NEXT",
        "properties": ["SINGLE"]
      },
      "condition": {
        "type": "AVIATOR",
        "expression": "porn_score >= 0.80"
      },
      "times": null,
      "untilCondition": null,
      "window": null,
      "afterMatchSkipStrategy": {
        "type": "NO_SKIP",
        "patternName": null
      },
      "type": "ATOMIC"
    },
    {
      "name": "violence_risk",
      "quantifier": {
        "consumingStrategy": "STRICT",
        "innerConsumingStrategy": "SKIP_TILL_NEXT",
        "properties": ["SINGLE"]
      },
      "condition": {
        "type": "AVIATOR",
        "expression": "violence_score >= 0.80"
      },
      "times": null,
      "untilCondition": null,
      "window": {
        "type": "FIRST_AND_LAST",
        "time": {
          "size": 10,
          "unit": "SECONDS"
        }
      },
      "afterMatchSkipStrategy": {
        "type": "NO_SKIP",
        "patternName": null
      },
      "type": "ATOMIC"
    }
  ],
  "edges": [
    {
      "source": "porn_risk",
      "target": "violence_risk",
      "type": "SKIP_TILL_NEXT"
    }
  ]
}
```

### 6.3 写入规则示例

```sql
INSERT INTO aviator_rules (
    rule_id,
    rule_name,
    rule_expression,
    status,
    description
) VALUES (
    'rule-porn-then-violence',
    '先涉黄后涉暴时序规则',
    '{
      "nodes": [
        {
          "name": "porn_risk",
          "quantifier": {
            "consumingStrategy": "STRICT",
            "innerConsumingStrategy": "SKIP_TILL_NEXT",
            "properties": ["SINGLE"]
          },
          "condition": {
            "type": "AVIATOR",
            "expression": "porn_score >= 0.80"
          },
          "times": null,
          "untilCondition": null,
          "window": null,
          "afterMatchSkipStrategy": {
            "type": "NO_SKIP",
            "patternName": null
          },
          "type": "ATOMIC"
        },
        {
          "name": "violence_risk",
          "quantifier": {
            "consumingStrategy": "STRICT",
            "innerConsumingStrategy": "SKIP_TILL_NEXT",
            "properties": ["SINGLE"]
          },
          "condition": {
            "type": "AVIATOR",
            "expression": "violence_score >= 0.80"
          },
          "times": null,
          "untilCondition": null,
          "window": {
            "type": "FIRST_AND_LAST",
            "time": {
              "size": 10,
              "unit": "SECONDS"
            }
          },
          "afterMatchSkipStrategy": {
            "type": "NO_SKIP",
            "patternName": null
          },
          "type": "ATOMIC"
        }
      ],
      "edges": [
        {
          "source": "porn_risk",
          "target": "violence_risk",
          "type": "SKIP_TILL_NEXT"
        }
      ]
    }',
    'ACTIVE',
    '同一videoId下，10秒内先涉黄高分再涉暴高分则命中'
);
```

### 6.4 CDC 输出数据示例

Flink CDC 输出的是 Debezium 风格变更记录。当前 `DynamicRuleEvaluator` 期望收到的简化 JSON 字符串结构如下。

新增或更新启用规则：

```json
{
  "op": "c",
  "before": null,
  "after": {
    "rule_id": "rule-porn-then-violence",
    "rule_name": "先涉黄后涉暴时序规则",
    "rule_expression": "{\"nodes\":[{\"name\":\"porn_risk\",\"quantifier\":{\"consumingStrategy\":\"STRICT\",\"innerConsumingStrategy\":\"SKIP_TILL_NEXT\",\"properties\":[\"SINGLE\"]},\"condition\":{\"type\":\"AVIATOR\",\"expression\":\"porn_score >= 0.80\"},\"times\":null,\"untilCondition\":null,\"window\":null,\"afterMatchSkipStrategy\":{\"type\":\"NO_SKIP\",\"patternName\":null},\"type\":\"ATOMIC\"},{\"name\":\"violence_risk\",\"quantifier\":{\"consumingStrategy\":\"STRICT\",\"innerConsumingStrategy\":\"SKIP_TILL_NEXT\",\"properties\":[\"SINGLE\"]},\"condition\":{\"type\":\"AVIATOR\",\"expression\":\"violence_score >= 0.80\"},\"times\":null,\"untilCondition\":null,\"window\":{\"type\":\"FIRST_AND_LAST\",\"time\":{\"size\":10,\"unit\":\"SECONDS\"}},\"afterMatchSkipStrategy\":{\"type\":\"NO_SKIP\",\"patternName\":null},\"type\":\"ATOMIC\"}],\"edges\":[{\"source\":\"porn_risk\",\"target\":\"violence_risk\",\"type\":\"SKIP_TILL_NEXT\"}]}",
    "status": "ACTIVE",
    "description": "同一videoId下，10秒内先涉黄高分再涉暴高分则命中",
    "version": 1
  }
}
```

停用规则：

```json
{
  "op": "u",
  "before": {
    "rule_id": "rule-porn-then-violence",
    "status": "ACTIVE"
  },
  "after": {
    "rule_id": "rule-porn-then-violence",
    "rule_expression": "{\"nodes\":[],\"edges\":[]}",
    "status": "DISABLED"
  }
}
```

删除规则：

```json
{
  "op": "d",
  "before": {
    "rule_id": "rule-porn-then-violence"
  },
  "after": null
}
```

---

## 7. 关键技术特性总结

| 类别 | 特性 | 技术实现 | 业务价值 |
|:---:|---|---|---|
| **引擎** | 动态规则热更新 | CDC BroadcastStream + `KeyedBroadcastProcessFunction` | 规则秒级生效，无需停机 |
| **引擎** | 官方 NFA 引擎 | `NFACompiler.compileFactory()` → `NFA.process()` | 等价 `CEP.pattern().process()` 语义 |
| **引擎** | 多规则并发 | `Map<String, CepProcessor>` 逐条遍历 | 无上限规则扩展 |
| **隔离** | 规则状态隔离 | `PrefixedKeyedStateStore` namespace 前缀 | 不同规则互不污染 |
| **分发** | 胖瘦分离分发 | 1 主流 + 3 Side Output | 一条数据四路落地，无冗余复制 |
| **运维** | 故障容错 | RocksDB + EXACTLY_ONCE + FailureRate | 作业异常自动恢复 |
| **架构** | 自包含部署 | 核心运行时类内迁至本模块 | 零外部模块依赖，独立编译运行 |
