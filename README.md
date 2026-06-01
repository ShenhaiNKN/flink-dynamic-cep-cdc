<p align="center">
  <b>Flink Dynamic CEP</b> — AI-powered Real-time Content Moderation with Hot‑Updatable Rule Engine &amp; Multi‑Channel Distribution
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Flink-1.17.1-blue?logo=apacheflink" alt="Flink">
  <img src="https://img.shields.io/badge/Java-8-orange" alt="Java 8">
  <img src="https://img.shields.io/badge/Self_Contained-28_classes_migrated-brightgreen" alt="Self-contained">
  <img src="https://img.shields.io/badge/CEP-NFA_Engine-purple" alt="NFA Engine">
</p>

---

## Architecture

```mermaid
graph TB
    subgraph CDC["flink-dynamic-cep-cdc (Self‑Contained)"]
        BIZ["cdc/ Business Layer<br/>━━━━━━━━━━━━━━━━<br/>ResultRuleEvaluator<br/>DynamicRuleEvaluator<br/>CepProcessor<br/>Source / Sink Factories"]
        MIG["dynamic/ + configuration/ + nfa/<br/>━━━━━━━━━━━━━━━━━━━━━━━━<br/>◀ 28 classes migrated from runtime<br/>CepJsonUtils / ConditionSpec<br/>GraphSpec / NodeSpec<br/>SharedBuffer (enhanced)"]
    end
    SDK["Flink CEP 1.17.1 SDK<br/>━━━━━━━━━━━━━━━━<br/>NFACompiler / NFA<br/>Pattern / IterativeCondition"]
    INFRA["Flink Infrastructure<br/>━━━━━━━━━━━━━━<br/>RocksDB State / Checkpoint<br/>Kafka / JDBC / HBase"]
    BIZ --> MIG --> SDK --> INFRA
```

> **Architecture Change**: The original `flink-dynamic-cep-runtime` module has been removed. All 28 migrated classes retain their original package paths (`org.apache.flink.cep.dynamic.*` / `org.apache.flink.cep.configuration.*` / `org.apache.flink.cep.nfa.*`) with zero code modifications.

### Data Flow Topology

```mermaid
graph LR
    subgraph Source["Sources"]
        A["Kafka ─ AI Inference Results"]
        B["MySQL CDC ─ Risk Rules Table"]
    end
    subgraph Engine["Rule Engine"]
        C["keyBy videoId"]
        D["BroadcastStream"]
        E["DynamicRuleEvaluator<br/>KeyedBroadcastProcessFunction<br/>Map&lt;ruleId, CepProcessor&gt;"]
    end
    subgraph Sink["Multi‑Channel Output"]
        F["Kafka ─ Hit Event Bus"]
        G["Kafka ─ ES Update"]
        H["ClickHouse ─ OLAP Dashboard"]
        I["HBase ─ DWD Wide Table"]
    end
    A --> C --> E
    B --> D --> E
    E -->|"Main"| F
    E -->|"Side‑1"| G
    E -->|"Side‑2"| H
    E -->|"Side‑3"| I
```

AI inference JSON is partitioned by `videoId`, then connected with the broadcast rule stream. Each event is matched against all active rules via the NFA engine. Matched events are dispatched through **1 main + 3 side outputs** to different downstream stores.

---

## Key Features

### Dynamic Rule Engine

The core operator [`DynamicRuleEvaluator`](flink-dynamic-cep-cdc/src/main/java/org/apache/flink/cep/cdc/function/DynamicRuleEvaluator.java) implements a `KeyedBroadcastProcessFunction` for dual‑stream processing.

**Matching Pipeline (equivalent to `CEP.pattern().process()` under the hood):**

```mermaid
sequenceDiagram
    participant JSON as JSON Pattern
    participant Utils as CepJsonUtils
    participant Spec as GraphSpec
    participant NFA as NFACompiler
    participant Engine as NFA Engine
    participant Event as Input Event
    participant Result as Match Result
    JSON->>Utils: convertJSONStringToPattern()
    Utils->>Spec: deserialize to GraphSpec
    Spec->>Spec: NodeSpec / ConditionSpec
    Spec->>NFA: toPattern() → Pattern object
    NFA->>NFA: compileFactory() → NFA
    NFA->>Engine: create NFA state machine
    Event->>Engine: NFA.process(event)
    Engine->>Engine: iterate SharedBuffer + NFAState
    Engine->>Result: Collection<Map<String, List>>
```

| Feature | Implementation |
|---|---|
| **Hot Update** | MySQL CDC → BroadcastStream → create/destroy `CepProcessor` without restart |
| **Multi‑Rule** | `Map<String, CepProcessor>` per event, short‑circuit on first match |
| **State Isolation** | `PrefixedKeyedStateStore` per rule (namespace prefix isolation) |
| **Rule Degradation** | Consecutive failures → exponential backoff cooling (30s base, 300s max) |
| **Dead Letters** | `deadLetterRecords` counter metric for silently dropped data |

### Dual‑Source Data Ingestion

| # | Source | Type | Factory | Purpose |
|:---:|---|---|---|---|
| 1 | AI Inference Results | **Kafka** | `KafkaSourceFactory` | Async AI cluster output (porn/violence scores, labels) |
| 2 | Risk Rules | **MySQL CDC** | `MySqlCdcSourceFactory` | Debezium binlog listener for `aviator_rules` table |

### Multi‑Channel Distribution (1‑in, 4‑out)

| Channel | Tag | Destination | Sink | Purpose |
|:---:|---|---|---|---|
| **Main** | — | Kafka | `KafkaSinkFactory` | Hit events → event bus → block/alert |
| **Side‑1** | `es-update-tags` | Kafka | `KafkaSinkFactory` | AI labels → ES inverted index update |
| **Side‑2** | `clickhouse-olap-metrics` | ClickHouse | `JdbcSinkFactory` | Scores &amp; hit flags → OLAP dashboard |
| **Side‑3** | `hbase-update-tags` | HBase | `HBaseAiTagsUpdateSink` | Full labels → DWD wide table |

---

## Project Structure

```
flink-dynamic-cep-cdc/src/main/java/org/apache/flink/cep/
│
├── ResultRuleEvaluatorAndRouter.java         Job entry point
├── cdc/                                    ── Business Layer (11 classes) ──
│   ├── function/
│   │   ├── DynamicRuleEvaluator.java          Dual-stream rule evaluator
│   │   ├── CepProcessor.java                  Per-rule NFA processor
│   │   ├── RuntimeContextKeyedStateStore.java State adapter
│   │   ├── PrefixedKeyedStateStore.java       Rule state isolation
│   │   └── SimpleCepTimerService.java         CEP TimerService impl
│   ├── source/
│   │   ├── KafkaSourceFactory.java
│   │   └── MySqlCdcSourceFactory.java
│   ├── sink/
│   │   ├── KafkaSinkFactory.java
│   │   ├── JdbcSinkFactory.java              JDBC batch sink (ClickHouse)
│   │   └── HBaseAiTagsUpdateSink.java         RichSink with static Connection pool
│   └── utils/
│       ├── StreamEnvFactory.java             Flink env bootstrap
│       └── OutputTagFactory.java
│
├── configuration/                           ── Migrated (1 class) ──
│   └── ObjectConfiguration.java
│
├── dynamic/                                 ── Migrated (26 classes) ──
│   ├── PatternWrapper.java
│   ├── condition/
│   │   ├── AviatorCondition.java
│   │   └── CustomArgsCondition.java
│   └── impl/json/
│       ├── deserializer/  (4 files)
│       ├── spec/  (16 files: GraphSpec, NodeSpec, ConditionSpec, etc.)
│       └── util/
│           └── CepJsonUtils.java             JSON ↔ Pattern conversion
│
└── nfa/sharedbuffer/                        ── Migrated (1 class) ──
    └── SharedBuffer.java                     Enhanced: 3‑param ctor + cache stats
```

---

## Environment &amp; Configuration

| Item | Value | Configurable |
|---|---|---|
| **Framework** | Apache Flink 1.17.1 | — |
| **State Backend** | RocksDB (incremental) | `flink.state.backend` |
| **Checkpoint** | EXACTLY_ONCE / 10s interval | `flink.checkpoint.*` |
| **Restart Strategy** | FailureRate (5 failures / 5min) | `flink.restart.*` |
| **Default Parallelism** | 4 | `flink.parallelism` |
| **Config File** | `application.properties` | All parameters externalized |

---

## MySQL Rule Table & CDC Example

The rule source listens to a MySQL table through Flink CDC. The runtime code reads the following fields from the CDC `after` / `before` payload:

| Field | Required | Purpose |
|---|---:|---|
| `rule_id` | Yes | Unique rule identifier. Used as the key in broadcast state. |
| `rule_expression` | Yes | CEP GraphSpec JSON. It is converted by `CepJsonUtils` into a Flink CEP `Pattern`, then compiled into an NFA. |
| `status` | Yes | `ACTIVE` loads or updates a rule. Any non-active value disables the rule. |

### MySQL Schema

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

### Rule Expression JSON

The following example expresses a temporal rule:

1. First event: `porn_score >= 0.80`
2. Next event for the same key: `violence_score >= 0.80`
3. The two events must occur within 10 seconds.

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

### Insert Example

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

### CDC Output Example

Flink CDC emits a Debezium-style change record. `DynamicRuleEvaluator` expects the simplified JSON string shape below.

Create or update an active rule:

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

Disable a rule:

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

Delete a rule:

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

## Build &amp; Run

### Prerequisites

- Java 8
- Maven 3.6+
- Apache Flink 1.17.1 cluster (or local IDE runtime)

### Build

```bash
mvn clean package -DskipTests
```

The shaded fat JAR is produced at `flink-dynamic-cep-cdc/target/flink-dynamic-cep-cdc-*.jar`.

### Submit to Flink

```bash
flink run -c org.apache.flink.cep.ResultRuleEvaluatorAndRouter \
    flink-dynamic-cep-cdc/target/flink-dynamic-cep-cdc-*.jar \
    --application.properties /path/to/application.properties
```

### IDE Runtime (IntelliJ)

Enable the `Flink Runtime Dependencies` Maven profile to resolve `provided`‑scope dependencies at runtime.

---

## 中文说明

本项目是一个基于 **Apache Flink CEP 官方 NFA 引擎** 的实时内容风控中台，核心能力：

- **动态规则热更新**：MySQL CDC 秒级捕获规则变更 → Flink BroadcastStream 全量下发 → 无需重启作业
- **官方 NFA 匹配**：等价于 `CEP.pattern().process()` 语法，使用相同的 `NFACompiler.compileFactory()` 编译 + `NFA.process()` 评估
- **胖瘦分离分发**：一条数据经 1 主流 + 3 路侧输出，同时写入 Kafka / ES / ClickHouse / HBase
- **自包含部署**：原 `flink-dynamic-cep-runtime` 模块中的 28 个类已全部内迁至本模块，零外部模块依赖

详细说明参见 [`flink-dynamic-cep-cdc模块功能说明.md`](flink-dynamic-cep-cdc模块功能说明.md)。

---

## License

Apache License 2.0
