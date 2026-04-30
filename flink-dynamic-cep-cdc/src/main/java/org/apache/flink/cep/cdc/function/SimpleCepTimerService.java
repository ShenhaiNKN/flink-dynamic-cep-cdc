package org.apache.flink.cep.cdc.function;

import org.apache.flink.cep.time.TimerService;

/**
 * CEP TimerService 简化实现（仅需 currentProcessingTime）。
 * 与 {@link org.apache.flink.cep.time.TimerService} 接口匹配。
 */
public class SimpleCepTimerService implements TimerService {

    @Override
    public long currentProcessingTime() {
        return System.currentTimeMillis();
    }
}
