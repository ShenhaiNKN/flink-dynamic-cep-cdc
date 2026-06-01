package org.apache.flink.cep.functions;

import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.configuration.Configuration;

/**
 * 兼容需要读取配置的动态条件实现。
 */
public abstract class AbstractCondition<T> extends IterativeCondition<T> {

    public void open(Configuration configuration) throws Exception {
        // 默认不做任何处理。
    }
}
