package org.apache.flink.cep.cdc.function;

import org.apache.flink.api.common.state.AggregatingState;
import org.apache.flink.api.common.state.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReducingState;
import org.apache.flink.api.common.state.ReducingStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;

/**
 * 带前缀的 KeyedStateStore 代理，为每个规则的 SharedBuffer 提供隔离的 state 命名空间。
 * 拦截 {@link #getMapState(MapStateDescriptor)} 调用，在 state 名称前添加规则前缀，
 * 避免不同规则的 SharedBuffer 使用相同的 state 名称产生冲突。
 */
public class PrefixedKeyedStateStore implements KeyedStateStore {

    private final KeyedStateStore delegate;
    private final String prefix;

    public PrefixedKeyedStateStore(KeyedStateStore delegate, String prefix) {
        this.delegate = delegate;
        this.prefix = prefix;
    }

    @Override
    public <T> ValueState<T> getState(ValueStateDescriptor<T> sd) {
        return delegate.getState(new ValueStateDescriptor<>(prefix + sd.getName(), sd.getSerializer()));
    }

    @Override
    public <T> ListState<T> getListState(ListStateDescriptor<T> sd) {
        return delegate.getListState(new ListStateDescriptor<>(prefix + sd.getName(), sd.getElementSerializer()));
    }

    @Override
    public <UK, UV> MapState<UK, UV> getMapState(MapStateDescriptor<UK, UV> sd) {
        return delegate.getMapState(new MapStateDescriptor<>(
                prefix + sd.getName(), sd.getKeySerializer(), sd.getValueSerializer()));
    }

    @Override
    public <T, ACC, OUT> AggregatingState<T, OUT> getAggregatingState(AggregatingStateDescriptor<T, ACC, OUT> sd) {
        // SharedBuffer 仅使用 getMapState()，以下方法直接委托
        return delegate.getAggregatingState(sd);
    }

    @Override
    public <T> ReducingState<T> getReducingState(ReducingStateDescriptor<T> sd) {
        return delegate.getReducingState(sd);
    }
}
