package org.apache.flink.cep.cdc.function;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * 核心规则引擎处理算子：接收数据流和规则广播流，使用 Flink CEP 官方 NFA 引擎动态评估。
 * <p>
 * 与 CEP.pattern(input, pattern).process(...) 语法等价：
 * <ol>
 *   <li>规则表达式（rule_expression）通过 CepJsonUtils.convertJSONStringToPattern() 转换为 Flink CEP Pattern</li>
 *   <li>通过 NFACompiler.compileFactory() 编译为 NFA</li>
 *   <li>每条数据经过 {@link CepProcessor} 的 NFA 处理，等价于 PatternStream.process()</li>
 *   <li>完全使用 Flink CEP 官方的 NFA 引擎进行匹配，不再手动提取 Condition</li>
 * </ol>
 * <p>
 * 规则降级策略：连续失败超阈值自动冷却，冷却期内跳过该规则，期满后试恢复。
 */
public class DynamicRuleEvaluator extends KeyedBroadcastProcessFunction<String, String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicRuleEvaluator.class);

    /** 连续失败阈值：达到此值后规则进入冷却 */
    private static final int MAX_CONSECUTIVE_FAILURES = 5;
    /** 冷却基础时长（毫秒） */
    private static final long BASE_COOLDOWN_MS = 30_000L;
    /** 最大冷却时长（毫秒），指数退避上限 */
    private static final long MAX_COOLDOWN_MS = 300_000L;

    /**
     * 规则失败追踪器：记录连续失败次数与冷却到期时间。
     */
    private static class RuleFailureTracker {
        int consecutiveFailures = 0;
        long cooldownUntilMs = 0L;

        boolean isCoolingDown(long nowMs) {
            return nowMs < cooldownUntilMs;
        }

        void recordFailure(long nowMs) {
            consecutiveFailures++;
            if (consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
                // 指数退避：每次冷却时长翻倍，上限 MAX_COOLDOWN_MS
                int exceedFactor = consecutiveFailures - MAX_CONSECUTIVE_FAILURES + 1;
                long cooldown = Math.min(BASE_COOLDOWN_MS * (1L << Math.min(exceedFactor, 5)), MAX_COOLDOWN_MS);
                cooldownUntilMs = nowMs + cooldown;
                LOG.warn("Rule cooling down for {}ms after {} consecutive failures", cooldown, consecutiveFailures);
            }
        }

        void reset() {
            consecutiveFailures = 0;
            cooldownUntilMs = 0L;
        }
    }

    private final MapStateDescriptor<String, String> ruleStateDescriptor;
    private final OutputTag<String> hbaseUpdateTag;
    private final OutputTag<String> esUpdateTag;
    private final OutputTag<String> clickhouseOlapTag;

    /** 每个规则对应的 NFA 处理器 */
    private transient Map<String, CepProcessor> cepProcessors;
    /** 规则失败追踪器（连续失败 → 冷却降级） */
    private transient Map<String, RuleFailureTracker> failureTrackers;
    /** KeyedStateStore 适配器 */
    private transient KeyedStateStore keyedStateStore;

    /** 死信计数器：记录 processElement 中异常丢弃的数据条数 */
    private transient Counter deadLetterCounter;

    public DynamicRuleEvaluator(MapStateDescriptor<String, String> ruleStateDescriptor,
                                 OutputTag<String> hbaseUpdateTag,
                                 OutputTag<String> esUpdateTag,
                                 OutputTag<String> clickhouseOlapTag) {
        this.ruleStateDescriptor = ruleStateDescriptor;
        this.hbaseUpdateTag = hbaseUpdateTag;
        this.esUpdateTag = esUpdateTag;
        this.clickhouseOlapTag = clickhouseOlapTag;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        cepProcessors = new HashMap<>();
        failureTrackers = new HashMap<>();
        keyedStateStore = new RuntimeContextKeyedStateStore(getRuntimeContext());

        // 注册监控指标
        deadLetterCounter = getRuntimeContext().getMetricGroup().counter("deadLetterRecords");
    }

    // ==================== 广播流：规则热更新 ====================

    @Override
    public void processBroadcastElement(String cdcJson, Context ctx, Collector<String> out) throws Exception {
        try {
            JSONObject binlogObj = JSON.parseObject(cdcJson);
            String op = binlogObj.getString("op");
            BroadcastState<String, String> ruleState = ctx.getBroadcastState(ruleStateDescriptor);

            if ("d".equals(op)) {
                // 删除规则
                JSONObject beforeObj = binlogObj.getJSONObject("before");
                String ruleId = beforeObj.getString("rule_id");
                ruleState.remove(ruleId);
                CepProcessor removed = cepProcessors.remove(ruleId);
                if (removed != null) removed.close();
                LOG.info("Removed Rule ID: {}", ruleId);
            } else {
                // 新增或更新规则
                JSONObject afterObj = binlogObj.getJSONObject("after");
                String ruleId = afterObj.getString("rule_id");
                String expression = afterObj.getString("rule_expression");
                String status = afterObj.getString("status");

                if ("ACTIVE".equalsIgnoreCase(status)) {
                    ruleState.put(ruleId, expression);
                    // 关闭旧处理器，创建新的 NFA 处理器
                    CepProcessor old = cepProcessors.remove(ruleId);
                    if (old != null) old.close();
                    cepProcessors.put(ruleId, new CepProcessor(ruleId, expression, keyedStateStore));
                    LOG.info("Loaded Active Rule ID: {}, Pattern JSON: {}", ruleId, expression);
                } else {
                    // 停用规则
                    ruleState.remove(ruleId);
                    CepProcessor removed = cepProcessors.remove(ruleId);
                    if (removed != null) removed.close();
                    LOG.info("Disabled Rule ID: {}", ruleId);
                }
            }
        } catch (Exception e) {
            LOG.error("Parse Broadcast Rule Failed: {}", cdcJson, e);
        }
    }

    // ==================== 主流：NFA 模式匹配 ====================

    @Override
    public void processElement(String aiResultJson, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        try {
            JSONObject resultObj = JSON.parseObject(aiResultJson);
            String videoId = resultObj.getString("videoId");

            // ============ 1. 动态规则引擎评估（Flink CEP NFA 官方匹配）============
            // 等价于 CEP.pattern(input, pattern).process(...) 的内部执行逻辑
            boolean isHit = false;
            String hitRuleId = "";

            for (Map.Entry<String, CepProcessor> entry : cepProcessors.entrySet()) {
                String ruleId = entry.getKey();
                CepProcessor processor = entry.getValue();

                // 规则降级检查：冷却期内跳过
                RuleFailureTracker tracker = failureTrackers.get(ruleId);
                long nowMs = System.currentTimeMillis();
                if (tracker != null && tracker.isCoolingDown(nowMs)) {
                    continue;
                }

                try {
                    if (processor.process(aiResultJson)) {
                        isHit = true;
                        hitRuleId = ruleId;
                        // 匹配成功，重置失败追踪
                        if (tracker != null) tracker.reset();
                        break;
                    }
                    // 未匹配但无异常，重置失败追踪
                    if (tracker != null) tracker.reset();
                } catch (Exception e) {
                    LOG.warn("CEP NFA match error on rule {}: {}", ruleId, e.getMessage());
                    // 记录失败，触发降级评估
                    RuleFailureTracker ft = failureTrackers.computeIfAbsent(ruleId, k -> new RuleFailureTracker());
                    ft.recordFailure(nowMs);
                }
            }

            // 命中高危风控规则 → 推送到事件总线
            if (isHit) {
                JSONObject hitEvent = new JSONObject();
                hitEvent.put("videoId", videoId);
                hitEvent.put("hitRuleId", hitRuleId);
                hitEvent.put("action", "BLOCK");
                hitEvent.put("timestamp", System.currentTimeMillis());
                out.collect(hitEvent.toJSONString());
            }

            // ============ 2. 胖瘦分离：多路数据分发 ============

            // 2.1 侧输出到 HBase
            ctx.output(hbaseUpdateTag, aiResultJson);

            // 2.2 侧输出到 ES Update
            JSONObject esTags = new JSONObject();
            esTags.put("videoId", videoId);
            esTags.put("ai_labels", resultObj.getJSONArray("labels"));
            ctx.output(esUpdateTag, esTags.toJSONString());

            // 2.3 侧输出到 ClickHouse
            JSONObject ckMetric = new JSONObject();
            ckMetric.put("videoId", videoId);
            ckMetric.put("porn_score", resultObj.getDouble("porn_score"));
            ckMetric.put("violence_score", resultObj.getDouble("violence_score"));
            ckMetric.put("is_hit", isHit ? 1 : 0);
            ckMetric.put("dt", new java.text.SimpleDateFormat("yyyy-MM-dd").format(new java.util.Date()));
            ctx.output(clickhouseOlapTag, ckMetric.toJSONString());

        } catch (Exception e) {
            LOG.error("Process AI Result Failed — data dropped to dead letter: {}", aiResultJson, e);
            deadLetterCounter.inc();
        }
    }
}
