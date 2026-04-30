package org.apache.flink.cep.cdc.function;

import org.apache.flink.api.common.functions.RuntimeContext;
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
 * 将 RuntimeContext 包装为 KeyedStateStore，供 SharedBuffer 使用。
 * KeyedBroadcastProcessFunction 的 RuntimeContext 天然支持 Keyed State 访问。
 */
public class RuntimeContextKeyedStateStore implements KeyedStateStore {

    private final RuntimeContext ctx;

    public RuntimeContextKeyedStateStore(RuntimeContext ctx) {
        this.ctx = ctx;
    }

    @Override
    public <T> ValueState<T> getState(ValueStateDescriptor<T> sd) {
        return ctx.getState(sd);
    }

    @Override
    public <T> ListState<T> getListState(ListStateDescriptor<T> sd) {
        return ctx.getListState(sd);
    }

    @Override
    public <UK, UV> MapState<UK, UV> getMapState(MapStateDescriptor<UK, UV> sd) {
        return ctx.getMapState(sd);
    }

    @Override
    public <T, ACC, OUT> AggregatingState<T, OUT> getAggregatingState(AggregatingStateDescriptor<T, ACC, OUT> sd) {
        return ctx.getAggregatingState(sd);
    }

    @Override
    public <T> ReducingState<T> getReducingState(ReducingStateDescriptor<T> sd) {
        return ctx.getReducingState(sd);
    }
}
