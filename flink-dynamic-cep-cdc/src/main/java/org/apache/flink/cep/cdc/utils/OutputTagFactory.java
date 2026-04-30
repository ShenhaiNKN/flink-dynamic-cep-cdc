package org.apache.flink.cep.cdc.utils;

import org.apache.flink.util.OutputTag;

/**
 * OutputTag 工厂类，通过传入 id 生成对应类型的 OutputTag 对象。
 */
public final class OutputTagFactory {

    private OutputTagFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 创建一个类型为 String 的 OutputTag。
     *
     * @param id 侧输出流的唯一标识
     * @return OutputTag&lt;String&gt; 实例
     */
    public static OutputTag<String> createStringTag(String id) {
        return new OutputTag<String>(id) {};
    }
}
