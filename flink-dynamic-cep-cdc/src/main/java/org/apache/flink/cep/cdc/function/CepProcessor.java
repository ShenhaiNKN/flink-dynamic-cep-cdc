package org.apache.flink.cep.cdc.function;

import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.cep.configuration.SharedBufferCacheConfig;
import org.apache.flink.cep.dynamic.impl.json.util.CepJsonUtils;
import org.apache.flink.cep.nfa.NFA;
import org.apache.flink.cep.nfa.NFAState;
import org.apache.flink.cep.nfa.NFAStateSerializer;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.nfa.compiler.NFACompiler;
import org.apache.flink.cep.nfa.sharedbuffer.SharedBuffer;
import org.apache.flink.cep.nfa.sharedbuffer.SharedBufferAccessor;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.time.TimerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 每个规则对应一个 CepProcessor，封装了完整的 Flink CEP NFA 匹配流程：
 * <pre>
 *   Pattern → NFACompiler.compileFactory() → NFA → NFA.process(SharedBufferAccessor, NFAState, event)
 * </pre>
 * 与 {@code CEP.pattern(input, pattern).process(...)} 语法使用完全相同的底层 NFA 引擎。
 */
public class CepProcessor implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CepProcessor.class);

    private final String ruleId;
    private NFA<String> nfa;
    private SharedBuffer<String> sharedBuffer;
    private AfterMatchSkipStrategy afterMatchSkipStrategy;
    private TimerService timerService;
    private ValueState<NFAState> nfaState;

    @SuppressWarnings("unchecked")
    public CepProcessor(String ruleId, String patternJson, KeyedStateStore keyedStateStore) throws Exception {
        this.ruleId = ruleId;

        // 步骤 1：JSON → Pattern（官方 CEP API）
        Pattern<?, ?> patternObj = CepJsonUtils.convertJSONStringToPattern(patternJson);
        Pattern<String, ?> pattern = (Pattern<String, ?>) patternObj;

        // 步骤 2：获取 AfterMatchSkipStrategy
        this.afterMatchSkipStrategy = Optional.ofNullable(pattern.getAfterMatchSkipStrategy())
                .orElse(AfterMatchSkipStrategy.noSkip());

        // 步骤 3：创建 SharedBuffer（按规则隔离状态，防止不同规则的 NFA 状态相互污染）
        PrefixedKeyedStateStore prefixedStore = new PrefixedKeyedStateStore(keyedStateStore, ruleId + "_");
        this.sharedBuffer = new SharedBuffer<>(prefixedStore, new StringSerializer(), new SharedBufferCacheConfig());
        this.nfaState = prefixedStore.getState(
                new ValueStateDescriptor<>("nfa-state", new NFAStateSerializer()));

        // 步骤 4：编译 NFA（官方 CEP 编译流程，等价于 CEP.pattern() 内部编译）
        NFACompiler.NFAFactory<String> nfaFactory = NFACompiler.compileFactory(pattern, false);
        this.nfa = nfaFactory.createNFA();
        // NFA.open(RuntimeContext, Configuration) 由 CepOperator 调用，用于注册序列化器和 UserCodeClassLoader。
        // 此处在 KeyedBroadcastProcessFunction 中独立使用 NFA，无 CepOperator 上下文，
        // 且所有 Condition 均由 AviatorCondition 外部引擎评估，不依赖 Flink 内部序列化机制，跳过 open() 无副作用。

        // 步骤 5：创建 CEP TimerService（当前场景仅需 currentProcessingTime）
        this.timerService = new SimpleCepTimerService();
    }

    /**
     * 处理单条数据，等价于 {@code PatternStream.process(PatternProcessFunction)} 中的匹配逻辑。
     * <p>
     * 核心流程：
     * <ol>
     *   <li>创建初始 NFAState</li>
     *   <li>调用 {@link NFA#process(SharedBufferAccessor, NFAState, Object, long, AfterMatchSkipStrategy, TimerService)}
     *       将事件输入 NFA 状态机</li>
     *   <li>NFA 内部自动评估 Pattern 中定义的所有 Condition（通过 {@code IterativeCondition.filter()}），
     *       不再需要手动提取 Condition 进行匹配</li>
     *   <li>返回匹配结果集合，非空即命中</li>
     * </ol>
     */
    public boolean process(String event) throws Exception {
        NFAState currentNfaState = nfaState.value();
        if (currentNfaState == null) {
            currentNfaState = nfa.createInitialNFAState();
        }

        try (SharedBufferAccessor<String> accessor = sharedBuffer.getAccessor()) {
            // 核心调用：将事件送入 NFA 状态机进行模式匹配
            // 此调用完全等价于 Flink CEP 内部的 CepOperator.processEvent() 逻辑
            Collection<Map<String, List<String>>> matches = nfa.process(
                    accessor,
                    currentNfaState,
                    event,
                    System.currentTimeMillis(),
                    afterMatchSkipStrategy,
                    timerService);
            nfaState.update(currentNfaState);
            return !matches.isEmpty();
        }
    }

    @Override
    public void close() {
        try {
            if (nfa != null) nfa.close();
            if (sharedBuffer != null) {
                sharedBuffer.releaseCacheStatisticsTimer();
                sharedBuffer.clear();
            }
        } catch (Exception e) {
            LOG.warn("Error closing CepProcessor for rule {}: {}", ruleId, e.getMessage());
        }
    }
}
