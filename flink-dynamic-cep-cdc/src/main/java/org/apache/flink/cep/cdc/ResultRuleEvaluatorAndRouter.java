package org.apache.flink.cep.cdc;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cep.cdc.function.DynamicRuleEvaluator;
import org.apache.flink.cep.cdc.sink.HBaseAiTagsUpdateSink;
import org.apache.flink.cep.cdc.sink.JdbcSinkFactory;
import org.apache.flink.cep.cdc.sink.KafkaSinkFactory;
import org.apache.flink.cep.cdc.source.KafkaSourceFactory;
import org.apache.flink.cep.cdc.source.MySqlCdcSourceFactory;
import org.apache.flink.cep.cdc.utils.OutputTagFactory;
import org.apache.flink.cep.cdc.utils.StreamEnvFactory;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * 实时风控中台：AI 算法结果处理与动态规则引擎任务
 *
 * 架构意义：
 * 1. 【动态规则引擎】：通过 Flink CDC 直连 MySQL 的 `aviator_rules` 表，作为广播流(BroadcastStream)。
 *    当风控人员在后台修改规则时，规则秒级下发到所有 TaskManager，利用 Flink CEP 官方的 NFA 引擎执行热更新。
 *    匹配流程等价于 CEP.pattern(input, pattern).process(PatternProcessFunction) 语法：
 *    - JSON Pattern → CepJsonUtils.convertJSONStringToPattern() → Pattern
 *    - Pattern → NFACompiler.compileFactory() → NFA
 *    - Event → NFA.process(SharedBufferAccessor, NFAState, event) → 匹配结果
 *    全程使用 Flink CEP 官方 NFA 引擎，不再手动提取 Condition 进行匹配。
 * 2. 【多路分发归档】：
 *    - Hit Event Sink: 命中的高危视频推送至 Kafka 风控事件总线，触发下游封禁/告警。
 *    - ClickHouse Sink: 将 AI 标签的聚合指标（如涉黄/涉暴分数段）写入 ClickHouse 供大屏分析。
 *    - ES Update Sink: 推送标签到 Kafka，供后续 Update ES 倒排索引。
 *    - HBase DWD Update: 将 AI 算出的分数通过 Partial Update 追加到明细大宽表中。
 */


public class ResultRuleEvaluatorAndRouter {

    private static final Logger LOG = LoggerFactory.getLogger(ResultRuleEvaluatorAndRouter.class);

    // 定义侧输出流标签：发往 ClickHouse (供大屏 OLAP 分析)
    private static final OutputTag<String> CLICKHOUSE_OLAP_TAG = OutputTagFactory.createStringTag("clickhouse-olap-metrics");
    // 定义侧输出流标签：发往 Kafka (准备 Update ES 倒排索引)
    private static final OutputTag<String> ES_UPDATE_TAG = OutputTagFactory.createStringTag("es-update-tags");
    // 定义侧输出流标签：发往 HBase (局部更新 DWD 宽表)
    private static final OutputTag<String> HBASE_UPDATE_TAG = OutputTagFactory.createStringTag("hbase-update-tags");

    public static void main(String[] args) throws Exception {
        // 加载外部配置
        ParameterTool pt = ParameterTool.fromPropertiesFile(
                ResultRuleEvaluatorAndRouter.class.getResourceAsStream("/application.properties"));
    
        // 通过工厂创建并配置 StreamExecutionEnvironment
        StreamExecutionEnvironment env = StreamEnvFactory.createEnv(pt);

        // 数据流 (Main Stream)：读取异步 AI 算法集群推理返回的结果
        KafkaSource<String> aiResultSource = KafkaSourceFactory.createStringSource(
                pt.get("kafka.source.bootstrap.servers"),
                pt.get("kafka.source.topic.ai.result"),
                pt.get("kafka.source.group.id"));

        DataStream<String> aiResultStream = env.fromSource(aiResultSource, WatermarkStrategy.noWatermarks(), "Kafka_AI_Result_Source")
                .uid(pt.get("uid.source.kafka.ai.result", "ai-result-kafka-source-001"));

        // 广播流 (Broadcast Stream)：通过 CDC 监听 MySQL 风控规则表
        MySqlSource<String> ruleCdcSource = MySqlCdcSourceFactory.createJsonSource(
                pt.get("mysql.hostname"),
                pt.getInt("mysql.port", 3306),
                pt.get("mysql.database"),
                pt.get("mysql.table"),
                pt.get("mysql.username"),
                pt.get("mysql.password"),
                pt.get("mysql.server.id", "5401"),
                StartupOptions.initial());

        DataStream<String> ruleStream = env.fromSource(ruleCdcSource, WatermarkStrategy.noWatermarks(), "MySQL_CDC_Rule_Source")
                .uid(pt.get("uid.source.mysql.cdc.rules", "mysql-cdc-rules-source-001"));

        // 定义广播状态描述符：<RuleId, AviatorExpression>
        MapStateDescriptor<String, String> ruleStateDescriptor = new MapStateDescriptor<>(
                "aviator_rules_state",
                BasicTypeInfo.STRING_TYPE_INFO,
                BasicTypeInfo.STRING_TYPE_INFO
        );
        BroadcastStream<String> broadcastRuleStream = ruleStream.broadcast(ruleStateDescriptor);

        // 核心计算：先 keyBy，再双流 Connect 执行动态规则评估
        // keyBy 使下游算子获得 KeyedState，供 Flink CEP 官方的 NFA + SharedBuffer 使用
        SingleOutputStreamOperator<String> hitEventStream = aiResultStream
                .keyBy(json -> {
                    JSONObject obj = JSON.parseObject(json);
                    return obj.getString("videoId");
                })
                .connect(broadcastRuleStream)
                .process(new DynamicRuleEvaluator(ruleStateDescriptor,
                        HBASE_UPDATE_TAG, ES_UPDATE_TAG, CLICKHOUSE_OLAP_TAG))
                .name("Dynamic_Aviator_Rule_Evaluator")
                .uid(pt.get("uid.process.broadcast.rule", "broadcast-rule-evaluator-001"));

        // 提取各路侧输出流
        DataStream<String> clickhouseStream = hitEventStream.getSideOutput(CLICKHOUSE_OLAP_TAG);
        DataStream<String> esUpdateStream = hitEventStream.getSideOutput(ES_UPDATE_TAG);
        DataStream<String> hbaseUpdateStream = hitEventStream.getSideOutput(HBASE_UPDATE_TAG);

        // ================== Sinks 多路分发落地 ==================

        // 主流 Sink: 将命中的高危视频推送到事件总线 (触发风控拦截)
        KafkaSink<String> hitEventKafkaSink = KafkaSinkFactory.createStringSink(
                pt.get("kafka.sink.bootstrap.servers"),
                pt.get("kafka.sink.topic.hit.event"));
        hitEventStream.sinkTo(hitEventKafkaSink)
                .name("Kafka_Hit_Event_Sink")
                .uid(pt.get("uid.sink.kafka.hit.event", "kafka-hit-event-sink-001"));

        // 侧流 Sink 1: 标签数据推入 Kafka，供 Update ES
        KafkaSink<String> esKafkaSink = KafkaSinkFactory.createStringSink(
                pt.get("kafka.sink.bootstrap.servers"),
                pt.get("kafka.sink.topic.es.update"));
        esUpdateStream.sinkTo(esKafkaSink)
                .name("Kafka_ES_Update_Sink")
                .uid(pt.get("uid.sink.kafka.es.update", "kafka-es-update-sink-001"));

        // 侧流 Sink 2: 聚合指标写入 ClickHouse (使用 JDBC Sink)
        String insertSql = String.format(
                "INSERT INTO %s (video_id, porn_score, violence_score, is_hit, dt) VALUES (?, ?, ?, ?, ?)",
                pt.get("clickhouse.table", "dws_ai_video_metrics"));

        JdbcStatementBuilder<String> ckStatementBuilder = (ps, jsonStr) -> {
            JSONObject metric = JSON.parseObject(jsonStr);
            ps.setString(1, metric.getString("videoId"));
            ps.setDouble(2, metric.getDouble("porn_score"));
            ps.setDouble(3, metric.getDouble("violence_score"));
            ps.setInt(4, metric.getIntValue("is_hit"));
            ps.setString(5, metric.getString("dt"));
        };

        clickhouseStream.addSink(JdbcSinkFactory.createSink(
                        insertSql,
                        ckStatementBuilder,
                        JdbcExecutionOptions.builder()
                                .withBatchSize(pt.getInt("clickhouse.sink.batch-size", 1000))
                                .withBatchIntervalMs(pt.getLong("clickhouse.sink.flush-interval", 2000L))
                                .withMaxRetries(pt.getInt("clickhouse.sink.max-retries", 3))
                                .build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(pt.get("clickhouse.url"))
                                .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                                .withUsername(pt.get("clickhouse.username", "default"))
                                .withPassword(pt.get("clickhouse.password", ""))
                                .build()
                )).name("ClickHouse_OLAP_Metrics_Sink")
                .uid(pt.get("uid.sink.clickhouse.olap", "clickhouse-olap-sink-001"));

        // 侧流 Sink 3: AI 标签局部追加到 HBase DWD 大宽表
        hbaseUpdateStream.addSink(new HBaseAiTagsUpdateSink())
                .name("HBase_AI_Tags_Update_Sink")
                .uid(pt.get("uid.sink.hbase.ai.update", "hbase-ai-update-sink-001"));

        // 启动拓扑
        env.execute("Result-Dynamic-Rule-Evaluator-Job");

    }

}
