package org.apache.flink.cep.cdc.sink;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 自定义 HBase Sink：用于将 AI 结果局部追加到 DWD 明细宽表中。
 * <p>
 * 通过 Flink 全局 JobParameters 读取 HBase 连接配置，
 * 将 JSON 格式的 AI 标签数据逐字段写入 HBase 的 ai_tags 列族。
 * <p>
 * 使用静态连接池实现 JVM 级别复用：同一 TaskManager 内多个并行度共享一条 HBase Connection，
 * 避免高并行度时耗尽 HBase 连接数。
 */
public class HBaseAiTagsUpdateSink extends RichSinkFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(HBaseAiTagsUpdateSink.class);

    /** JVM 级别共享连接（HBase Connection 线程安全，官方建议单例） */
    private static volatile Connection sharedConnection;
    /** 连接引用计数，引用归零时物理关闭 */
    private static int connectionRefCount = 0;
    /** 连接锁 */
    private static final Object connectionLock = new Object();

    private Table dwdTable;
    private byte[] familyAiBytes;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        ParameterTool pt = (ParameterTool) getRuntimeContext().getExecutionConfig().getGlobalJobParameters();

        // 使用静态锁保证 JVM 内只创建一条 HBase Connection（引用计数管理）
        synchronized (connectionLock) {
            if (sharedConnection == null) {
                org.apache.hadoop.conf.Configuration hbaseConfig = HBaseConfiguration.create();
                hbaseConfig.set("hbase.zookeeper.quorum", pt.get("hbase.zookeeper.quorum", "localhost"));
                hbaseConfig.set("hbase.zookeeper.property.clientPort", pt.get("hbase.zookeeper.property.clientPort", "2181"));
                sharedConnection = ConnectionFactory.createConnection(hbaseConfig);
                LOG.info("HBase Connection created at TaskManager JVM level");
            }
            connectionRefCount++;
            LOG.debug("HBase Connection refCount={}, subtaskIndex={}",
                    connectionRefCount, getRuntimeContext().getIndexOfThisSubtask());
        }
        dwdTable = sharedConnection.getTable(TableName.valueOf(
                pt.get("hbase.dwd.table.video_detail", "risk:dwd_video_detail")));
        familyAiBytes = Bytes.toBytes(pt.get("hbase.dwd.column.family.ai", "ai_tags"));
    }

    @Override
    public void invoke(String aiJson, Context context) throws Exception {
        JSONObject factObj = JSON.parseObject(aiJson);
        String videoId = factObj.getString("videoId");
        if (videoId == null) return;

        Put put = new Put(Bytes.toBytes(videoId));
        for (String column : factObj.keySet()) {
            if ("videoId".equals(column)) continue;
            String value = factObj.getString(column);
            if (value != null) {
                put.addColumn(familyAiBytes, Bytes.toBytes(column), Bytes.toBytes(value));
            }
        }
        dwdTable.put(put);
    }

    @Override
    public void close() throws Exception {
        try {
            if (dwdTable != null) dwdTable.close();
        } finally {
            synchronized (connectionLock) {
                connectionRefCount--;
                if (connectionRefCount <= 0 && sharedConnection != null) {
                    sharedConnection.close();
                    sharedConnection = null;
                    LOG.info("HBase Connection closed (last subtask)");
                }
            }
        }
        super.close();
    }
}
