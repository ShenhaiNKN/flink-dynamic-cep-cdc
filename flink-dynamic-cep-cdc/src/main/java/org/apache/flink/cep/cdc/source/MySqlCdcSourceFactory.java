package org.apache.flink.cep.cdc.source;

import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;

/**
 * MySQL CDC Source 工厂类，用于快速创建基于 JSON Debezium 反序列化的 MySqlSource。
 */
public final class MySqlCdcSourceFactory {

    private MySqlCdcSourceFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 创建一个 MySqlSource&lt;String&gt;，使用 JsonDebeziumDeserializationSchema 反序列化。
     *
     * @param hostname       MySQL 主机地址
     * @param port           MySQL 端口
     * @param databaseList   监听的数据库列表（支持正则）
     * @param tableList      监听的表列表（支持正则）
     * @param username       MySQL 用户名
     * @param password       MySQL 密码
     * @param serverId       CDC server-id
     * @param startupOptions 启动模式
     * @return MySqlSource&lt;String&gt; 实例
     */
    public static MySqlSource<String> createJsonSource(String hostname, int port, String databaseList,
                                                        String tableList, String username, String password,
                                                        String serverId, StartupOptions startupOptions) {
        return MySqlSource.<String>builder()
                .hostname(hostname)
                .port(port)
                .databaseList(databaseList)
                .tableList(tableList)
                .username(username)
                .password(password)
                .serverId(serverId)
                .startupOptions(startupOptions)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();
    }
}
