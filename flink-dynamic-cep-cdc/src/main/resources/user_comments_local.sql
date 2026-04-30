CREATE TABLE IF NOT EXISTS user_data.user_comments_local ON CLUSTER cluster_2s_2r
(
    -- ================= 1. 基础核心标识 (Basic IDs) =================
    `comment_id` UUID COMMENT '评论全局唯一ID',
    `post_id` String COMMENT '被评论的内容ID(文章/视频/商品等)',
    `user_id` UInt64 COMMENT '发表评论的用户ID',
    `parent_comment_id` UUID COMMENT '父评论ID(若是直接回复某条评论, 否则为空)',
    `root_comment_id` UUID COMMENT '根评论ID(用于楼中楼结构，指向第一层级评论)',
    `reply_to_user_id` UInt64 COMMENT '被回复的目标用户ID',
    `trace_id` String COMMENT '全链路追踪ID(日志系统对接)',
    `session_id` String COMMENT '用户会话ID',

    -- ================= 2. 内容正文与富文本属性 (Content & Rich Media) =================
    `content` String COMMENT '评论正文纯文本',
    `content_length` UInt16 COMMENT '正文长度',
    `language` LowCardinality(String) COMMENT '语种识别(如zh-CN, en-US)',
    `has_image` UInt8 DEFAULT 0 COMMENT '是否有图: 0-否, 1-是',
    `has_video` UInt8 DEFAULT 0 COMMENT '是否有视频: 0-否, 1-是',
    `has_audio` UInt8 DEFAULT 0 COMMENT '是否有语音/音频: 0-否, 1-是',
    `has_emoji` UInt8 DEFAULT 0 COMMENT '是否包含Emoji表情: 0-否, 1-是',
    `has_url` UInt8 DEFAULT 0 COMMENT '是否包含外链: 0-否, 1-是',
    `image_urls` Array(String) COMMENT '图片链接列表(可存储多张图)',
    `video_url` String COMMENT '视频链接(如果有)',
    `audio_url` String COMMENT '语音链接(如果有)',
    `audio_duration` UInt16 COMMENT '语音时长(秒)',
    `mentions_user_ids` Array(UInt64) COMMENT '艾特(@)的用户ID列表',
    `hashtags` Array(String) COMMENT '带的话题标签列表',
    `ext_info` Map(String, String) COMMENT '扩展信息(KV格式)，用于动态扩充且不需要加减列的属性',

    -- ================= 3. 用户上下文状态 (User Context at Comment Time) =================
    `user_level` UInt8 COMMENT '发表评论时用户的等级',
    `user_vip_status` UInt8 COMMENT '发表评论时用户的VIP状态: 0-非VIP, 1-普通VIP, 2-超级VIP',
    `is_author_reply` UInt8 DEFAULT 0 COMMENT '是否为帖子/文章作者本人的评论: 0-否, 1-是',
    `user_follower_count` UInt32 COMMENT '发表评论时用户的粉丝数(快照)',

    -- ================= 4. 交互与统计指标 (Metrics & Interactions) =================
    `like_count` UInt32 DEFAULT 0 COMMENT '点赞数',
    `dislike_count` UInt32 DEFAULT 0 COMMENT '点踩数(不喜欢)',
    `reply_count` UInt32 DEFAULT 0 COMMENT '子回复数(楼中楼数量)',
    `share_count` UInt32 DEFAULT 0 COMMENT '被分享数',
    `report_count` UInt32 DEFAULT 0 COMMENT '被举报次数',
    `view_count` UInt32 DEFAULT 0 COMMENT '曝光/浏览次数',
    `favorite_count` UInt32 DEFAULT 0 COMMENT '被收藏次数',
    `conversion_count` UInt32 DEFAULT 0 COMMENT '带来的直接转化次数(如: 点击评论区商品链接购买)',

    -- ================= 4.5 运营与商业化标识 (Operations & Monetization) =================
    `is_official` UInt8 DEFAULT 0 COMMENT '是否为官方下场评论: 0-否, 1-是',
    `is_kol` UInt8 DEFAULT 0 COMMENT '发表者是否为KOL/大V: 0-否, 1-是(快照)',
    `kol_tier` LowCardinality(String) COMMENT 'KOL层级(S级, A级, B级, 尾部)',
    `is_commercial` UInt8 DEFAULT 0 COMMENT '是否为商业化/带货评论: 0-否, 1-是',
    `product_id` String COMMENT '关联的商品ID(如果有带货/商品橱窗)',
    `coupon_id` String COMMENT '关联的优惠券ID(如果有派发福利)',
    `is_robot_reply` UInt8 DEFAULT 0 COMMENT '是否为官方机器人自动回复(如: 触发关键词回复): 0-否, 1-是',
    `is_pinned_by_admin` UInt8 DEFAULT 0 COMMENT '是否被运营后台强行置顶: 0-否, 1-是',
    `admin_pin_reason` String COMMENT '运营置顶/推荐的备注原因',
    `campaign_tags` Array(String) COMMENT '命中的运营活动标签(如: "春节集五福", "双11大促")',
    `user_badge` Array(String) COMMENT '用户佩戴的运营勋章(如: "铁粉", "神评制造机")',
    `reward_amount` Decimal(10,2) COMMENT '该评论被打赏的金额(如果有打赏功能)',
    `reward_currency` LowCardinality(String) COMMENT '打赏货币类型(如: CNY, USD, Coin)',

    -- ================= 5. 状态与审核风控基础打分 (Status & Basic Moderation) =================
    `status` Int8 DEFAULT 1 COMMENT '业务状态: 0-待审, 1-正常发布, 2-仅自己可见, 3-用户主动删除, 4-系统强制折叠',
    `audit_status` Int8 DEFAULT 0 COMMENT '审核状态: 0-未审, 1-机审通过, 2-人审通过, 3-机审拒绝, 4-人审拒绝',
    `audit_time` DateTime COMMENT '审核完成时间',
    `reject_reason` String COMMENT '拒绝/违规原因说明',
    `is_top` UInt8 DEFAULT 0 COMMENT '是否被作者置顶: 0-否, 1-是',
    `is_hot` UInt8 DEFAULT 0 COMMENT '是否为神评/热评标识: 0-否, 1-是',

    -- ================= 6. 设备与客户端环境 (Device & Client) =================
    `client_ip` IPv4 COMMENT '客户端IPv4(使用ClickHouse原生IPv4类型)',
    `client_ipv6` IPv6 COMMENT '客户端IPv6',
    `device_id` String COMMENT '设备指纹/唯一标识(如IMEI, IDFA)',
    `device_brand` LowCardinality(String) COMMENT '手机品牌(Apple, Huawei, Xiaomi等)',
    `device_model` LowCardinality(String) COMMENT '手机型号(iPhone 15 Pro, Mate 60等)',
    `os_name` LowCardinality(String) COMMENT '操作系统(iOS, Android, Windows)',
    `os_version` String COMMENT '系统版本号',
    `app_version` String COMMENT '客户端APP版本号',
    `network_type` LowCardinality(String) COMMENT '网络环境(WIFI, 4G, 5G)',
    `carrier` LowCardinality(String) COMMENT '运营商(如: 移动, 联通, 电信)',

    -- ================= 7. 流量来源与归因 (Traffic & Attribution) =================
    `source_channel` LowCardinality(String) COMMENT '发表场景/来源渠道(如: 信息流推荐页, 搜索结果页, 个人主页, 消息通知)',
    `ab_test_group` String COMMENT '发评时命中的AB实验组标识',
    `campaign_id` String COMMENT '如果是活动期间产生的评论，记录活动ID',

    -- ================= 8. 地理位置信息 (Geo Location) =================
    `longitude` Float64 COMMENT '经度(发评时GPS)',
    `latitude` Float64 COMMENT '纬度(发评时GPS)',
    `country` LowCardinality(String) COMMENT '国家代码/名称(由IP或GPS解析)',
    `province` LowCardinality(String) COMMENT '省份/州',
    `city` LowCardinality(String) COMMENT '城市',
    `district` LowCardinality(String) COMMENT '区县',
    `ip_location_text` String COMMENT 'IP解析出来的地理位置展示文本(如: "IP属地: 广东")',

    -- ================= 9. AI 向量搜索与自然语言处理 (AI NLP & Vector Features) =================
    `text_embedding` Array(Float32) COMMENT '评论文本大模型向量(如768维/1024维，用于RAG或语义搜索)',
    `topic_ids` Array(UInt32) COMMENT '文本分类/主题模型提取的Topic ID列表(如 LDA或BERT多分类)',
    `keywords_extracted` Array(String) COMMENT 'NLP自动提取的核心实体/关键词',
    `intent_type` LowCardinality(String) COMMENT '用户意图识别(如: 提问, 吐槽, 赞美, 建议, 闲聊, 催更)',
    `emotion_type` LowCardinality(String) COMMENT '细粒度情绪识别(如: 愤怒, 喜悦, 悲伤, 惊讶, 期待)',
    `is_semantic_duplicate` UInt8 DEFAULT 0 COMMENT '是否语义重复(如水军复制粘贴的控评): 0-否, 1-是',
    `similar_comment_id` UUID COMMENT '如果判定为语义重复，指向的源评论ID',

    -- ================= 10. 推荐算法核心打分模型 (Recommendation & Ranking Models) =================
    `quality_score_v1` Float32 COMMENT '主推模型质量综合打分(决定默认排序权重)',
    `quality_score_v2` Float32 COMMENT '实验模型质量综合打分(用于AB测试)',
    `ctr_predict` Float32 COMMENT '预估点击率/点赞率(pCTR/pLike，由推荐模型在线推理填入)',
    `author_affinity_score` Float32 COMMENT '用户与作者的亲密度图谱打分(亲密度高的评论优先展示)',
    `pagerank_score` Float32 COMMENT '评论节点在社交图谱/互动树中的影响力打分',
    `diversity_score` Float32 COMMENT '用户贡献多样性打分(防止评论区全是一种声音)',

    -- ================= 11. AI 信任与安全/风控大模型 (Trust & Safety / Risk Control Models) =================
    `toxicity_score` Float32 COMMENT '恶意/有毒言论检测概率(0~1，越高越恶毒)',
    `profanity_score` Float32 COMMENT '脏话/低俗言论检测概率(0~1)',
    `political_risk_score` Float32 COMMENT '涉政高危违规检测概率(0~1)',
    `ad_probability` Float32 COMMENT '引流/黑灰产广告检测概率(0~1)',
    `bot_probability` Float32 COMMENT '水军/机器人账号行为模型检测概率(0~1)',
    `spam_score` Float32 COMMENT '传统反作弊系统打分综合(0~1，分数越高越像垃圾评论)',
    `sentiment_score` Float32 COMMENT '情感倾向分析得分(-1~1，从极度负面到极度正面)',
    `image_nsfw_score` Float32 COMMENT '多模态模型：配图涉黄涉暴检测概率(0~1)',

    -- ================= 12. 时间维度与版本控制 (Time & Partitions) =================
    `created_at` DateTime64(3) COMMENT '评论创建时间(精确到毫秒)',
    `updated_at` DateTime64(3) COMMENT '最后修改时间(如果有编辑评论功能)',
    `deleted_at` DateTime64(3) COMMENT '删除时间(软删除用)',
    `version` UInt64 DEFAULT toUnixTimestamp64Milli(now64(3)) COMMENT '版本号，用于ReplacingMergeTree去重(通常用时间戳)',
    `created_date` Date MATERIALIZED toDate(created_at) COMMENT '创建日期(系统自动生成，用于底层文件分区)',
    `created_hour` UInt8 MATERIALIZED toHour(created_at) COMMENT '创建小时(系统自动生成，用于分析分时活跃度)',

    -- ================= 13. 跳数索引 (Skip Indexes) 优化查询 =================
    INDEX idx_user_id user_id TYPE minmax GRANULARITY 3,
    INDEX idx_content content TYPE ngrambf_v1(3, 512, 2, 0) GRANULARITY 5,
    INDEX idx_ip client_ip TYPE set(0) GRANULARITY 5
    )
    ENGINE = ReplicatedReplacingMergeTree(
                                             '/clickhouse/tables/{cluster}/{shard}/user_data/user_comments_local',
                                             '{replica}',
                                             version
                                         )
    PARTITION BY created_date
    ORDER BY (post_id, created_at, comment_id)
    PRIMARY KEY (post_id, created_at)
    TTL created_date + INTERVAL 3 YEAR -- 数据生命周期：自动清理3年前的数据
    SETTINGS index_granularity = 8192, merge_with_ttl_timeout = 86400;
