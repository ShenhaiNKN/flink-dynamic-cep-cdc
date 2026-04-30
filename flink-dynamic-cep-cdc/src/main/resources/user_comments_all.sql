CREATE TABLE IF NOT EXISTS user_data.user_comments_all ON CLUSTER cluster_2s_2r
AS user_data.user_comments_local
    ENGINE = Distributed(
                            cluster_2s_2r,              -- 集群名称 (Macros中定义)
                            user_data,                  -- 数据库名
                            user_comments_local,        -- 本地真实表名
                            cityHash64(user_id)         -- 分片路由键 (Sharding Key): 确保同一个用户的评论路由到同一个分片上
    );
