package org.apache.flink.cep.cdc.utils;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Flink StreamExecutionEnvironment 构建工具类，根据 ParameterTool 配置创建并配置好 Checkpoint、状态后端、重启策略等。
 */
public final class StreamEnvFactory {

    private StreamEnvFactory() {
        throw new UnsupportedOperationException("Utility class should not be instantiated");
    }

    /**
     * 根据配置参数创建并配置 StreamExecutionEnvironment。
     *
     * @param pt 参数工具（通常已从 args 和 properties 文件加载）
     * @return 配置完成的 StreamExecutionEnvironment
     */
    public static StreamExecutionEnvironment createEnv(ParameterTool pt) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(pt);
        env.setParallelism(pt.getInt("flink.parallelism", 4));

        // ================= 配置 Checkpoint =================
        if (pt.getBoolean("flink.checkpoint.enable", true)) {
            env.enableCheckpointing(pt.getLong("flink.checkpoint.interval", 10000L), CheckpointingMode.EXACTLY_ONCE);
            CheckpointConfig cpConfig = env.getCheckpointConfig();
            cpConfig.setCheckpointTimeout(pt.getLong("flink.checkpoint.timeout", 60000L));
            cpConfig.setMinPauseBetweenCheckpoints(pt.getLong("flink.checkpoint.min.pause", 2000L));
            if (pt.getBoolean("flink.checkpoint.externalized.cleanup", true)) {
                cpConfig.setExternalizedCheckpointCleanup(
                        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
            }
            String cpDir = pt.get("flink.checkpoint.dir");
            if (cpDir != null && !cpDir.isEmpty()) {
                cpConfig.setCheckpointStorage(cpDir);
            }
        }

        // ================= 配置状态后端 =================
        if ("rocksdb".equalsIgnoreCase(pt.get("flink.state.backend", "rocksdb"))) {
            env.setStateBackend(
                    new EmbeddedRocksDBStateBackend(pt.getBoolean("flink.state.backend.incremental", true)));
        }

        // ================= 配置 HDFS 用户 =================
        if (pt.get("HADOOP_USER_NAME") != null) {
            System.setProperty("HADOOP_USER_NAME", pt.get("HADOOP_USER_NAME"));
        }

        // ================= 配置重启策略 =================
        env.setRestartStrategy(RestartStrategies.failureRateRestart(
                pt.getInt("flink.restart.failure-rate.max-failures-per-interval", 5),
                Time.milliseconds(pt.getLong("flink.restart.failure-rate.failure-rate-interval", 300000L)),
                Time.milliseconds(pt.getLong("flink.restart.failure-rate.delay", 10000L))
        ));

        return env;
    }
}
