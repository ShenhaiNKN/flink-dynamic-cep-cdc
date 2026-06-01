package org.apache.flink.cep;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.cep.cdc.function.DynamicRuleEvaluator;
import org.apache.flink.cep.cdc.utils.OutputTagFactory;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

/**
 * DynamicRuleEvaluator 本地冒烟测试。
 *
 * <p>不依赖 Kafka/MySQL/ClickHouse/HBase。该任务先向广播流发送一条 Debezium 风格的 CDC 规则变更，
 * 再发送多条 AI 结果事件，并将主流和侧输出结果全部打印到控制台。
 */
public class LocalCdcPrintSimulation {

    private static final OutputTag<String> CLICKHOUSE_OLAP_TAG =
            OutputTagFactory.createStringTag("clickhouse-olap-metrics");
    private static final OutputTag<String> ES_UPDATE_TAG =
            OutputTagFactory.createStringTag("es-update-tags");
    private static final OutputTag<String> HBASE_UPDATE_TAG =
            OutputTagFactory.createStringTag("hbase-update-tags");

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);

        String activeRuleCdc = activeRuleCdc(
                "rule-porn-then-violence",
                sequentialRiskRulePatternJson());

        DataStream<String> ruleStream = env.fromElements(activeRuleCdc)
                .name("Mock_CDC_Rule_Source");

        DataStream<String> aiResultStream = env.fromElements(
                        aiResult("video-001", 0.91, 0.20, "porn-risk-only"),
                        aiResult("video-002", 0.20, 0.86, "violence-risk-only"),
                        aiResult("video-003", 0.92, 0.10, "sequence-step-1-porn"),
                        aiResult("video-003", 0.15, 0.88, "sequence-step-2-violence"))
                .map(value -> {
                    Thread.sleep(500L);
                    return value;
                })
                .name("Mock_AI_Result_Source")
                .assignTimestampsAndWatermarks(WatermarkStrategy.noWatermarks());

        MapStateDescriptor<String, String> ruleStateDescriptor = new MapStateDescriptor<>(
                "aviator_rules_state",
                BasicTypeInfo.STRING_TYPE_INFO,
                BasicTypeInfo.STRING_TYPE_INFO);
        BroadcastStream<String> broadcastRuleStream = ruleStream.broadcast(ruleStateDescriptor);

        SingleOutputStreamOperator<String> hitEventStream = aiResultStream
                .keyBy(json -> JSONObject.parseObject(json).getString("videoId"))
                .connect(broadcastRuleStream)
                .process(new DynamicRuleEvaluator(
                        ruleStateDescriptor,
                        HBASE_UPDATE_TAG,
                        ES_UPDATE_TAG,
                        CLICKHOUSE_OLAP_TAG))
                .name("Dynamic_Rule_Evaluator_Local_Print");

        hitEventStream.print("HIT_EVENT");
        hitEventStream.getSideOutput(ES_UPDATE_TAG).print("ES_UPDATE");
        hitEventStream.getSideOutput(CLICKHOUSE_OLAP_TAG).print("CLICKHOUSE_METRIC");
        hitEventStream.getSideOutput(HBASE_UPDATE_TAG).print("HBASE_UPDATE");

        env.execute("Local CDC Rule Dynamic CEP Print Simulation");
    }

    private static String activeRuleCdc(String ruleId, String ruleExpressionJson) {
        JSONObject after = new JSONObject();
        after.put("rule_id", ruleId);
        after.put("rule_expression", ruleExpressionJson);
        after.put("status", "ACTIVE");

        JSONObject cdc = new JSONObject();
        cdc.put("op", "c");
        cdc.put("before", null);
        cdc.put("after", after);
        return cdc.toJSONString();
    }

    private static String sequentialRiskRulePatternJson() {
        JSONObject firstNode = patternNode(
                "porn_risk",
                "porn_score >= 0.80",
                null);
        JSONObject secondNode = patternNode(
                "violence_risk",
                "violence_score >= 0.80",
                window("FIRST_AND_LAST", 10, "SECONDS"));

        JSONObject edge = new JSONObject();
        edge.put("source", "porn_risk");
        edge.put("target", "violence_risk");
        edge.put("type", "SKIP_TILL_NEXT");

        JSONObject graph = new JSONObject();
        graph.put("nodes", new JSONArray().fluentAdd(firstNode).fluentAdd(secondNode));
        graph.put("edges", new JSONArray().fluentAdd(edge));
        return graph.toJSONString();
    }

    private static JSONObject patternNode(String name, String aviatorExpression, JSONObject window) {
        JSONObject condition = new JSONObject();
        condition.put("type", "AVIATOR");
        condition.put("expression", aviatorExpression);

        JSONObject quantifier = new JSONObject();
        quantifier.put("consumingStrategy", "STRICT");
        quantifier.put("innerConsumingStrategy", "SKIP_TILL_NEXT");
        quantifier.put("properties", new JSONArray().fluentAdd("SINGLE"));

        JSONObject afterMatchSkipStrategy = new JSONObject();
        afterMatchSkipStrategy.put("type", "NO_SKIP");
        afterMatchSkipStrategy.put("patternName", null);

        JSONObject node = new JSONObject();
        node.put("name", name);
        node.put("quantifier", quantifier);
        node.put("condition", condition);
        node.put("times", null);
        node.put("untilCondition", null);
        node.put("window", window);
        node.put("afterMatchSkipStrategy", afterMatchSkipStrategy);
        node.put("type", "ATOMIC");
        return node;
    }

    private static JSONObject window(String type, long size, String unit) {
        JSONObject time = new JSONObject();
        time.put("size", size);
        time.put("unit", unit);

        JSONObject window = new JSONObject();
        window.put("type", type);
        window.put("time", time);
        return window;
    }

    private static String aiResult(
            String videoId, double pornScore, double violenceScore, String label) {
        JSONObject event = new JSONObject();
        event.put("videoId", videoId);
        event.put("porn_score", pornScore);
        event.put("violence_score", violenceScore);
        event.put("labels", new String[] {label});
        event.put("eventTime", System.currentTimeMillis());
        return event.toJSONString();
    }
}
