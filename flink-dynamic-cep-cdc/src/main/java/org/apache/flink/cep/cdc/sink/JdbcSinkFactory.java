package org.apache.flink.cep.cdc.sink;

import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/**
 * JDBC Sink 工厂类，用于快速创建 JDBC SinkFunction。
 */
public final class JdbcSinkFactory {

    private JdbcSinkFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 创建一个 JDBC Sink，用于将 String 类型数据批量写入数据库。
     *
     * @param insertSql         INSERT SQL 语句
     * @param statementBuilder  将 String 数据映射到 PreparedStatement 参数的回调
     * @param executionOptions  JDBC 批量写入执行选项
     * @param connectionOptions JDBC 连接选项
     * @param <T>               数据类型
     * @return SinkFunction&lt;T&gt; 实例
     */
    public static <T> SinkFunction<T> createSink(String insertSql,
                                                  JdbcStatementBuilder<T> statementBuilder,
                                                  JdbcExecutionOptions executionOptions,
                                                  JdbcConnectionOptions connectionOptions) {
        return JdbcSink.sink(insertSql, statementBuilder, executionOptions, connectionOptions);
    }

    /**
     * 创建一个 JDBC Sink，使用默认的批量写入选项。
     *
     * @param insertSql         INSERT SQL 语句
     * @param statementBuilder  将 String 数据映射到 PreparedStatement 参数的回调
     * @param connectionOptions JDBC 连接选项
     * @param <T>               数据类型
     * @return SinkFunction&lt;T&gt; 实例
     */
    public static <T> SinkFunction<T> createSink(String insertSql,
                                                  JdbcStatementBuilder<T> statementBuilder,
                                                  JdbcConnectionOptions connectionOptions) {
        return createSink(insertSql, statementBuilder,
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(2000L)
                        .withMaxRetries(3)
                        .build(),
                connectionOptions);
    }
}
