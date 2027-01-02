# deal-monitor · 家庭快消好价监控与个人实买账本（v1.1.37）

用一个 Telegram 私聊机器人，查看快消日用品好价、记录个人实付、回看家庭月度花费。适合个人在 **Linux / VPS / NAS** 上用 **Docker Compose V2** 自托管，也支持先在空目录完成本机自检，再逐项接入 Telegram、DeepSeek 与线报酷。

本仓库为脱敏后的通用版本，不包含任何个人地区偏好、真实订单截图、实盘统计或私有部署路径。模板默认采用保守配置：干跑（`DRY_RUN=true`）、关闭商品图片、关闭自动月报、关闭自动管理员日报（`ENABLE_ADMIN_DAILY_REPORT=false`）、关闭关注群广播（`WATCH_BROADCAST_ENABLED=false`，关注提醒默认仅私聊）、纯牛奶/酸奶进口门禁默认关闭（`dairy_import_only: false`，可用 `DAIRY_IMPORT_ONLY` 显式覆盖）、企业微信自建应用默认关闭（六项 `WECOM_*` 全部留空）、每日模型调用上限 10 次、地区留空，方便先跑通再按需开启。

**v1.1.37 企业微信部门推送、统一三档标签与大漏全员广播（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与全部开源安全默认不变；`config/rules.example.yaml` 字节不变，`.env.example` 与 `docker-compose.yml` 仅新增空默认 `WECOM_TO_PARTIES=` 透传，`steal_radar.broadcast_tg` / `broadcast_wecom` 默认仍为 `false`，老配置行为 100% 不变。
- **企业微信部门推送（`WECOM_TO_PARTIES`）**：`app/config.py` 新增 `WECOM_MAX_PARTIES = 100`、`WECOM_PARTY_RE = r"[1-9][0-9]*"`（ASCII）与纯函数 `parse_wecom_to_parties()`，严格拒绝 `bool`/非字符串/前导零/`0`/负数/`@all`/空白/Unicode 数字/超过 2147483647/超过 100 项；`Settings.wecom_to_parties` 与 `wecom_configured` / `wecom_config_error` 支持仅配用户或仅配部门；`/healthz.wecom` 保持精确 7 键，`recipients = len(users) + len(parties)`；`docker-compose.yml` 透传 `WECOM_TO_PARTIES`，`.env.example` 保持空默认。
- **统一三大对外分类标签（5 处渲染点）**：TG 私聊/公开卡片、企微产品卡、V2 海报与标题徽标、大漏 TG/企微卡片统一为 `🔥 囤货刚需`（hot，`#DC2626`）、`🟢 日常好价`（normal，`#16A34A`）、`🟢 降价提醒`（price_drop，`#EA580C`）；`steal_alert` 的 `scored` 与 `strict` 模式及全部 `deal_type` 均为 `🔥 囤货刚需｜...`，`scored` 保留 `好价评分：X 分`，`STEAL_SYSTEM_PROMPT`/`STEAL_SCORED_SYSTEM_PROMPT` 原文未动；`POSTER_LEGACY_BADGES` 同时接受新旧徽标（`囤货刚需`/`🔥 囤货刚需`/`破底漏价`/`🔥 破底漏价`；`日常好价`/`🟢 日常好价`/`常规好价`/`🟢 常规好价`）且新徽标改变 `poster_cache_key`。
- **全链路部门受众与防回扩**：`app/wecom.py` 新增 `_canonical_parties`/`intersect_parties`/`_parse_rejected_parties`，对裸 `str`/`bytes` 一律拒绝（绝不把 `"12"` 拆成 `["1","2"]`）；`_make_public_meta` 仅在部门非空时写 `to_parties`（纯用户载荷键集合不变）；`validate_wecom_meta` 对 `to_users`/`to_parties` 严格类型检查且至少一方非空；`WeComClient` 仅在非空时写入 `touser`/`toparty`，`_classify_message_response` 同时处理 `invaliduser`/`unlicenseduser`/`invalidparty`（`wecom_partial`/`wecom_rejected_all`），`_authorize_recipients` 对 `None`/非法 dict/非法类型 fail-closed 且只收窄用户与部门，`send_card` 初始与 token 重试均同步收窄。`watch_outlet_context`/`steal_wecom_context`/关注提醒/大漏上下文/`_sync_wecom_row_tx` 与 `app/notifications.py` 的清理、pre/post 校验、封面 `poster_v2` 上线与异常恢复、发送授权、resolver 和 `send_card(parties=...)` 全链路透传；混合模式删除部门配置后不会从队列旧 `to_parties` 回扩，`@all` 永不回退到部门配置。
- **测试与验证**：新增 `tests/test_phase68.py` 17 项纯合成回归（部门解析/配置/健康检查/打包透传；meta 类型与纯部门/纯用户载荷、invalidparty 部分/全拒、token 重试、binding 取消、裸字符串与授权 fail-closed、显式收件人不回退；统一标签五点、旧徽标兼容与缓存键隔离；纯部门 `poster_v2` 上传成功与失败回退、混合模式防回扩、`_sync_wecom_row_tx` 纯部门/混合交集与不扩权、`watch` 纯部门卡、`steal_alert` scored/strict 全量广播/企微与矛盾仅私聊、老 mock 兼容；版本号）；本仓库全量 **727 项**（149.161s / OK）、clean-env **727 项**（147.914s / OK），无跳过/无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（1.369s）、`v112_checks` 25/25（3.222s）、`v116_checks` 49/50（12.721s，1 项为与 v1.1.36 相同的历史旧断言 `test_recovery_replay`）、独立边界 `v1126_checks` 2/2（0.196s）、`verify_categories.py` 38/45/1080/675；默认值/selfcheck `1.1.37` 通过（新增默认 `wecom_to_parties == ()`、`broadcast_tg=false`、`broadcast_wecom=false` 校验）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.36 动态相对偏离熔断、大漏分时段累积配额、评分矛盾降级私聊与启动预热（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与全部开源安全默认不变；`config/rules.example.yaml` 字节不变，新增开关默认关闭（`relative_anomaly_ratio: 0.0`、`steal_radar.time_bucket_quota: false`），老配置行为 100% 不变。
- **动态相对偏离熔断（默认 `0.0` 关闭）**：`app/config.py` 新增可选规则键 `relative_anomaly_ratio: float = 0.0`（范围 `[0.0, 0.8]`），`strict_types=True` 严格拒绝 `bool`/非数字/NaN/Inf/越界，普通启动对非法值收敛到 `0.0`/`0.8` 并记入 `relative_anomaly_warnings`，`summarize_rules` 暴露数值并合并告警；`app/pipeline.py` 仅在 `calc.ok && order_total_known && ledger_eligible && not display_only` 时延后价格记忆读写，待基准构建完成后按 Layer 1 本地中位数（`local_days >= 3`）、否则 Layer 2 同类头部中位数（`cohort_days >= 3`）、否则冷启动 `cold_start_baseline` 取激活参考价，当折算单价严格低于 `参考价 × ratio` 时返回 `dropped_unpriceable` 与 `relative_anomaly=True`，复用 `_prepare_below_lower_bound_alert(override_unit_price=eff)` 仅向管理员私聊发送警示卡（快照金额字段全部置 `None`、`buy_url=None`、`can_oneclick_buy=0`）；即时与延迟落盘均严格跳过 `price_history` 与 `price_memory` 写入（`dry_run`/`muted`/无通知也不泄漏脏数据，普通 `missing_spec` 价格记忆不受影响），`app/main.py` 无论 `below_lower_bound_broadcast` 是否开启都禁止相对异常生成 TG 频道广播或企微公开副本，阻止媒体 `buy_url` 覆盖快照，补算反证判定返回 `True`；`RuntimeRulesSnapshot`/`app.state` 透传并在热重载迁移中保护非默认 `relative_anomaly_ratio` 不漏写。
- **大漏 `scored` 分时段累积配额（默认 `false` 关闭）**：`app/config.py` 扩展 `steal_radar.time_bucket_quota: bool = False`；开启后在 `mode="scored"` 下按北京时间对 `daily_eval_cap` 施加累积上限（00:00–08:59 ≤15%、09:00–16:59 ≤50%、17:00–23:59 ≤100%，向上取整且至少 1），早间/白天未用完自动顺延并保留至少 50% 给晚高峰；预检与模型调用闭包均使用有效上限，触限跳过原因为 `quota_time_bucket_cap`，关闭或 `strict` 模式继续原 `quota_eval_cap`；status 暴露 `time_bucket_quota` 与 `effective_eval_cap`。
- **大漏 9~10 分矛盾布尔值降级私聊 + 启动预热 2 小时滚动窗口**：`validate_steal_model_output` 在 `scored=True`、`score >= 9` 且 `is_mega_deal is not True` 时写入 `alert["score_contradiction"] = True`，`_evaluate_candidate` 跳过公开 `broadcasts` 与企微 `wecom_notification`（即使二者开关开启）仅保留 TG 私聊，TG 卡片追加 `⚠️ <i>模型评分与大漏标志矛盾，已降级仅私聊复核。</i>`；`meta_persist` 在 scored 成功项追加 `score`、`category_tag`、`scored_item_key`（持久化于既有 `notify_queue.source`，零 Schema）；`app/db.py` 新增只读 `list_recent_steal_scored_metas`（仅主行 `kind='steal_alert'` 且 `status IN ('pending','sending','sent')`），`StealRadarManager.start()` 与首次 scored 检查前调用 `_warm_scored_history` 恢复近 2 小时记录并去重排序，启动后同款/间隔/同品类 8 分限流继续生效。
- **企微封面上传超时细化**：`WeComClient.upload_image` 将 `httpx.ConnectTimeout` 记为 `wecom_cover_connect_timeout`（请求未发出）、`httpx.ReadTimeout` 记为 `wecom_cover_read_timeout`（服务端可能已受理）、其余 `httpx.TimeoutException` 仍为 `wecom_cover_timeout`；全部保持 `category="ambiguous"`，不重试、不重复扣减月额度。
- **测试与验证**：新增 `tests/test_phase67.py` 20 项纯合成回归（相对偏离 Layer 1/2/冷启动阈值、默认关闭不拦截、`dry_run`/`muted`/延迟路径零写入、普通 `missing_spec` 记忆继续写、端到端 `_process_pending_event` 在 `below_lower_bound_broadcast=True` 下零公开广播/企微且快照 `buy_url=None`、配置严格校验/普通收敛/热重载保护/快照发布；分时段配额 buckets/跳过原因/关闭与 strict/闭包竞态映射；9~10 分矛盾校验、TG 提示、控制组公开副本与矛盾组仅私聊、source 元数据；启动预热恢复 pending 元数据并拦住同款/间隔/同品类限流；企微三种超时原因；版本号）；本仓库全量 **710 项**（137.660s / OK）、clean-env **710 项**（143.025s / OK），无跳过/无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（1.228s）、`v112_checks` 25/25（2.945s）、`v116_checks` 49/50（11.767s，1 项为与 v1.1.35 相同的历史旧断言 `test_recovery_replay`）、独立边界 `v1126_checks` 2/2（0.184s）、`verify_categories.py` 38/45/1080/675；默认值/selfcheck `1.1.36` 通过（新增默认 `relative_anomaly_ratio=0.0`、`time_bucket_quota=false` 校验）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.35 值得买免触发词评分、大漏标题品牌去重与空 `下单:` 占位清洗（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与全部开源安全默认不变；`config/rules.example.yaml` 字节不变，`mode="strict"` 行为 100% 不变。
- **`bypass_trigger_sources` 支持 `xianbao_zdm`**：`app/steal_radar.py:_has_trigger_or_signal` 在 `mode="scored"` 下仅要求 `source in bypass_trigger_sources` 且存在明确价格信号 `has_price=True`，不再额外写死 `source in _TRIGGER_SOURCES`；`strict` 模式仍严格要求可信来源 + `trigger_keywords`；`hard_blacklist`（新客/首单/临期）、`global_product_exclusions`、`noise_blocklist`、`dead_text`、`dynamic_blocklist` 与 `pre_model_price_conflict` 全部照常先拦截。
- **大漏卡片品牌名去重**：新增未转义原文辅助 `_dedupe_brand_prefix(brand, item)`（NFKC + casefold，保留 ASCII 字母数字边界：`A`/`Apple 耳机`、`Mi`/`Mini 音箱` 不去重），TG `build_steal_tg_html` 先在原始文本上去重再经 `_escape_alert_field(..., 120)` 输出；企微 `render_wecom_steal_card` 对 `_wecom_plain` 后的 brand/item 执行同规则去重，避免 `【大漏】 示例牌 示例牌牙刷` 一类重复。
- **大漏「怎么买」空 `下单:` 占位清洗**：`app/deal_validation.py` 将 `下单` 加入空短链可删除标签，`下单:` 后紧跟分号/行尾/边界前瞻标签时才删除，带实际内容如 `下单:实付44.5元` 原样保留；TG `build_steal_tg_html` 先 `strip_empty_buy_step_stubs` 再转义、企微 `render_wecom_steal_card` 先清洗再 `_wecom_plain`，空行不再输出买法行。
- **测试与验证**：新增 `tests/test_phase66.py` 5 项纯合成回归（`xianbao_zdm` scored 免触发词/无价格/strict/其他 bypass/黑名单/全局排除/死车；TG/WeCom 品牌去重含大小写/全角/ASCII 边界；空 `下单:` 与有内容 `下单:实付` 清洗；版本号）；本仓库全量 **690 项**（151.614s / OK）、clean-env **690 项**（148.049s / OK），无跳过/无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（1.330s）、`v112_checks` 25/25（3.488s）、`v116_checks` 49/50（13.928s，1 项为与 v1.1.34 相同的历史旧断言 `test_recovery_replay`）、独立边界 `v1126_checks` 2/2（0.200s）、`verify_categories.py` 38/45/1080/675；默认值/selfcheck `1.1.35` 通过；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.34 企微封面降级日志脱敏、空买法占位清洗与可选大漏评分模式（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与全部开源安全默认不变；`config/rules.example.yaml` 字节不变，`STEAL_SYSTEM_PROMPT` 原文一字节不改。
- **企微海报封面降级 WARNING 脱敏**：`app/notifications.py` 在 `rate_limit` / `ambiguous` / `permanent` / `retry` 降级分支及 `ok` 但托管 URL 非法的降级分支记录 `qid/category/reason/code`；`code` 仅接受非 bool 的纯整数，否则打印 `None`，绝不打印 URL、token、CorpID、Secret、图片字节或响应体，原返回值/计数器/熔断/回退行为不变。
- **展示层清洗「怎么买」空短链标签**：零 `app.*` 依赖的 `app/deal_validation.py:strip_empty_buy_step_stubs` 清除剥离 URL 后残留的 `加购:;`、`去购买:`、`下单链接:`、`领券链接:`、`直达链接:`、`购买链接:`、`直达购买:`、`订单截图(点击放大):`、`订单截图（点击放大）:`、`订单截图:` 等空占位；边界前瞻标签（含领券/下单/券后/凑单/实付）仅作判界不误删有内容条目；`app/cards.py:_load_buy_steps` 与 `app/wecom.py:_desc_line5` 均清洗步骤与 fallback `how_to_buy`，全空时 `_desc_line5` 返回 `None`。
- **可选 `scored` 大漏评分模式（默认 `strict`，老配置行为 100% 不变）**：`app/config.py` 新增可选键 `mode="strict"|"scored"`、`score_min=8`、`score_hourly_cap=10`、`score8_interval_minutes=15`、`score8_category_hourly_cap=2`、`bypass_trigger_sources=[]`，普通模式非法值告警收敛 `strict`，`strict_types=True` 对非法类型/枚举报错，整数键自动边界收敛；`app/llm_parser.py` 新增独立 `STEAL_SCORED_SYSTEM_PROMPT` 要求 `1~10` 整数 `score` 及分层标准；`scored` 下配置来源且带明确价格可免触发词进入评分，仍严格保留 `hard_blacklist`、`global_product_exclusions`、`noise_blocklist`、`dead_text`、`dynamic_blocklist` 与价格冲突检查。
- **评分校验、滚动窗口与卡片展示**：`validate_steal_model_output(..., scored=True)` 先校验纯整数 `score`（拒绝字符串/小数/bool/缺失/越界），`< score_min` 拦截，`score<9` 必须 `is_mega_deal=true`，`9~10` 可穿透矛盾的 `false`，但仍须 `confidence="high"`、原文数字/URL/联系方式/品牌品名/数字依据等全部既有校验；`StealRadarManager` 以单一规则快照同时决定 Prompt 与校验，使用内存 `_scored_history`（零 DB Schema）对 `<9` 分执行同款 120 分钟去重、近 60 分钟总量 ≤10（含 8/9/10）、8 分最小间隔 15 分钟、近 60 分钟同品类 8 分 ≤2 四道检查，`9~10` 穿透四道检查且仍受 `daily_eval_cap` / `daily_push_cap` 硬上限；仅 `confirm_steal_push` 成功后追加历史；TG 与企微卡片对整数评分显示 `【大漏】` 前缀与 `好价评分：X 分`，`strict` 标题/描述完全不变。
- **测试与验证**：新增 `tests/test_phase65.py` 10 项纯合成品牌与独立规则回归（企微降级日志脱敏、空买法标签五组正负例、配置默认/边界/严格类型、免触发词与黑名单/排除/死车/无价格、评分校验边界、TG/企微卡片、四道滚动窗口与 9/10 穿透、确认失败不追加、版本号）；本仓库全量 **685 项**（140.214s / OK）、clean-env **685 项**（138.420s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（1.325s）、`v112_checks` 25/25（3.355s）、`v116_checks` 50 项中 49 通过、1 项为与 v1.1.33 相同的历史旧断言 `test_recovery_replay`（未改外部脚本）、独立边界 `v1126_checks` 2/2（0.174s，v1.1.33 成熟期语义继续通过）、`verify_categories.py` 38 品类/45 组/1080 公开断言/675 品牌检查；默认值/selfcheck `1.1.34` 通过（版本 1.1.34、内置 38 全开/自定义 0/冷却 0、deepseek-flash、每日 10、23 命令、网站 200/错 token 401）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.33 成熟期 `memory_price_drop` 公开副本门槛修复（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录、零新增依赖与全部开源安全默认不变；`config/rules.example.yaml` 字节不变。
- **修复成熟期公开门槛绕过**：`app/pipeline.py` 的 `cold_public_blocked` 在品类满 3 个完整日进入 `local_exact` / `local_cohort` 后，不再直接放行 `memory_price_drop`。`local_days>=3` 严格对齐 `classify_alert` 第一层：`eff > local_median × 0.90 + 1e-9` 拦截公开；`cohort_days>=3`（且 local 未成熟）对齐第二层：`eff > cohort_median × 0.85 + 1e-9` 拦截公开；禁止第一层向第二层穿层回退。数值读取使用 `_positive_finite_float` 安全转换，拒绝 `None`/bool/非正/NaN/Inf/无效类型。
- **缺失中位数与冷启动边界**：成熟层中位数缺失、非正、NaN/Inf 或类型无效时回退 `cold_start_baseline`（`price >= baseline` 拦截）；冷启动期（少于 3 个完整日）完全保持 v1.1.26 行为；`outcome.benchmark is None` 的早退分支通过只读 SQLite 查询 `query_local_stats` / `query_cohort_local_stats` 取成熟天数与中位数；成熟期纯 `cold_history_low` 仍不拦截。
- **只拦公开副本**：仅影响 `broadcast:*`（TG 频道）与 `wecom:*`（企微）公开副本；TG 私聊、价格记忆、`price_history` 账本、正常 `normal` / `hot` 推送一律不变；`public_blocked=cold_baseline` 日志/原因字段保持兼容，`app/main.py` 调用点未改。
- **测试与验证**：新增 `tests/test_phase64.py` 8 项纯合成品牌与独立测试规则回归（local_exact/local_cohort 边界、缺失/非正/NaN 中位数回退、`benchmark is None` SQLite 查询、成熟 `cold_history_low`、normal/hot 不受影响、辅助函数与版本常量、端到端成熟高价 `memory_price_drop` 仅保留账本与 TG 私聊而拦截公开、达标好价三端入队）；`tests/test_phase57.py` 仅更新成熟期无中位数回退基线的两处断言。本仓库全量 **675 项**（151.851s / OK）、clean-env **675 项**（133.180s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（1.413s）、`v112_checks` 25/25（3.617s）、`v116_checks` 50 项中 49 通过、1 项为与 v1.1.32 相同的历史旧断言 `test_recovery_replay`（未改外部脚本）、独立边界脚本按 v1.1.33 成熟回退基线语义更新后 2/2（0.240s）；版本统一 `1.1.33`（`app/__init__.py`、Dockerfile、Compose、启动日志、帮助与测试断言），开源默认值/selfcheck `1.1.33` 通过（版本 1.1.33、内置 38 全开/自定义 0/冷却 0、deepseek-flash、每日 10、23 命令、网站 200/错 token 401）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.32 整单数量复核与跨分句赠品识别（A/B，零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-11"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保留 v1.1.31 整件/单箱/每箱证据/同品类赠品修复、v1.1.30 外包装基础防护、v1.1.29 外包装重复相乘与赠品“正装”修复、v1.1.28 张数后缀与赠品抽数保护、v1.1.27 纸品张/抽保守校验、v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.32`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **A 整单总量不重复乘件数**：`app/calculator.py` 只用主品原始标题与摘要的完整证据区分整单、每件、每箱与下单数量。明确整单总数 T 时校验 `packs_per_item × buy_quantity = T`；明确拍/下单件数时校验 `buy_quantity` 一致；整单共 N 箱与每箱 Q 包只用于验证整单总数一次，不再乘件数；明确每件 N 箱时按 `Q×N` 得每件包数再乘实际件数。`拍3件，整单共72包，共3箱` 配 `每箱24包` 时 24×3（72包/7200抽/72标准单位/6990分/0.9708333333元每100抽）通过，72×3、216×1、72×1 均返回 `quantity_conflict`；`每件共72包，每件3箱，每箱24包，拍3件，整单共216包` 的 72×3 正确通过（216包/216标准单位），不无条件禁止乘法；`每箱24包拍3箱`、`每件24包拍3件` 及单件多箱 72×1 等既有正例保留。矛盾总量、整单共2箱与共72包不一致、明确拍3件填36×2 等均保守拒绝，保留缺规格、每箱证据归并和类型安全诊断。
- **B 赠品引导语跨分句生效**：纸品解析区分已完成赠品描述与仅引导语/数量的未完成片段；“赠品1份，”“赠品，”“另赠一份；”等之后的同品类商品名和完整规格仍归属赠品，逗号、分号、换行、冒号、括号及全角/空白不得让赠品恢复成主品，赠品张/抽/层/内外包装数和购买指令不参与主品校验。明确主品标志（主品/本品/主商品规格等）或已完成赠品短语后的独立明确主品描述仍可恢复；主品仅张数保持 `zhang_needs_verify`，主品明确抽数与模型冲突保持 `zhang_vs_chou_conflict`。`320张×24包` 配 `赠品1份，抽纸80抽×24包` 拒绝；`320张×24包（80抽/包）` 配 `赠品1份，抽纸100抽×2包` 按主品 1920抽/19.2标准单位/2390分/1.2447916667元每100抽正常入账，卡片和记忆只用主品；旧暂缓的③保持冻结（三种写法仍 `zhang_needs_verify`、0 标准单位）。
- **版本与副作用**：`CALC_VERSION` 由 `p2.1-calc-10` 升为 `p2.1-calc-11`，新旧缓存键不同；`PROMPT_VERSION`、现有提示词与 `WECOM_FORMAT_VERSION` 不变，保留旧缓存不清库。`compute_price` 早拦截沿用 `quantity_conflict` / `zhang_needs_verify` / `zhang_vs_chou_conflict`；`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与专用原因；`build_price_memory_observation`、直接/传入 `calc` 记忆入口、延迟提交、旧缓存错误 JSON 与手动记账均拒绝且无行情、价格记忆观察、同款记忆、卡片、待发/去重、关注记录或三渠道通知副作用。
- **测试与验证**：新增 `tests/test_phase63.py` 14 项合成回归（A1–A6 整单/每件/每箱/总量矛盾/单件多箱/既有回归、B1–B3 跨分句赠品正反例、A+B 交叉、旧③冻结、非纸品对照、版本缓存键与手动记账，以及 A/B 正反完整事件事务、预置更贵同款记忆零增量、旧缓存错误 JSON、低价正例仍可通知）；本仓库全量 **667 项**（157.074s / OK）、clean-env **667 项**（154.992s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.574s）、`v112_checks` 25/25（4.894s）；`v116_checks` 50 项中 49 通过、1 项既有旧语义断言 `test_recovery_replay`（沿用 v1.1.26 冷启动候选仅私聊口径，未修改外部脚本；v1.1.31 基线同项 49/50），独立 `deal_monitor_v1126_checks.py` 2/2（0.189s）；旧③三种写法与 v1.1.31 基线逐项一致；默认值自检 `1.1.32` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。


**v1.1.31 整件数量、每箱证据与同品类赠品定向修复（R1/R2/R3，零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-10"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保留 v1.1.30 外包装基础防护、v1.1.29 外包装重复相乘与赠品“正装”修复、v1.1.28 张数后缀与赠品抽数保护、v1.1.27 纸品张/抽保守校验、v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.31`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **R1 整件和单箱的数量关系**：`app/calculator.py` 只使用主品原始标题与摘要，区分每箱内包数、每件箱数、每件内包数、下单数量及单位、整单总包数。`共72包，3箱装，每箱24包，下单1件` 按一件内含 3 箱、每件 72 包校验：`packs_per_item=72,buy_quantity=1` 通过；`24×1`、`24×3`、`72×3`、`216×1` 均返回 `quantity_conflict`（`outer_pack_double_count`），不静默改写正确值。`每箱24包，拍3箱`、`每箱24包×3箱`、`每件24包拍3件` 按 24×3 校验通过；无明确下单指令时保留总量 72×1 与单箱 24×3 等合法分解；总数、箱数、每箱数、单位或件数矛盾均拒绝，否定下单和赠品数字不参与证明购买数量。
- **R2 重复、互补和冲突的每箱证据**：按容器单位、最小包装单位和每箱数量归并同一主品证据，可选乘数单独处理；缺失乘数只表示未提供，不作为 0、1 或另一组冲突数量；重复出现不累乘，互补证据保留唯一明确乘数；相同每箱数量配不同明确乘数、每箱数量矛盾或单位冲突均保守返回 `quantity_conflict`。标题/摘要互换业务结果一致；诊断信息只对同类型值排序并将缺失乘数、容器单位和最小单位分开，消除 `None` 与整数、字符串与整数混排的排序异常。
- **R3 同品类赠品的作用范围**：纸品解析识别“赠抽纸80抽×24包”“赠纸巾80抽×2包”等短语中的纸品名称属于赠品名；同一赠送短语内仅显式主品标志可恢复主品，跨标点/跨字段且独立可信的主品描述仍可恢复。赠品抽数、张数、层数、内外包装数和购买指令不污染主品；主品只有张数时仍为 `zhang_needs_verify`，模型错填且主品明确抽数冲突仍为 `zhang_vs_chou_conflict`；主品明确 80 抽时，同品类赠品 100 抽×2 包不触发误拒，按主品 1920 抽 / 19.2 标准单位 / 2390 分 / 1.2447916667 元每100抽入账，卡片和记忆仅使用主品规格。保留后置赠品、跨标点赠品、赠正装、主品在前/在后及券、配送、每箱和非纸品保护。
- **版本与副作用**：`CALC_VERSION` 由 `p2.1-calc-9` 升为 `p2.1-calc-10`，新旧缓存键不同；`PROMPT_VERSION`、现有提示词与 `WECOM_FORMAT_VERSION` 不变，保留旧缓存不清库。`compute_price` 早拦截沿用 `quantity_conflict` / `zhang_needs_verify` / `zhang_vs_chou_conflict`；`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与专用原因；`build_price_memory_observation`、直接记忆入口（含 `calc=None` / 传入 `calc`）、延迟提交、旧缓存错误 JSON 与手动记账均拒绝且无行情、记忆观察、同款记忆、卡片、待发/去重、关注记录或三渠道通知副作用。旧暂缓的③保持冻结：“每包共80抽”“80抽纸巾”“80抽/包，买1箱”仍为 `zhang_needs_verify`、0 标准单位。
- **测试与验证**：新增 `tests/test_phase62.py` 12 项合成回归（R1 整件/单箱与错乘、R2 重复/互补/冲突每箱证据、R3 同品类赠品正反例、旧③冻结、v1.1.30 中文/全角/跨字段/否定/后置赠品/非纸品回归、版本缓存键，以及 R1/R2/R3 正反完整事件事务、预置更贵同款记忆零增量、旧缓存错误 JSON、低价正例仍可通知）；本仓库全量 **653 项**（157.205s / OK）、clean-env **653 项**（152.454s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.588s）、`v112_checks` 25/25（5.100s）；`v116_checks` 50 项中 49 通过、1 项既有旧语义断言 `test_recovery_replay`（沿用 v1.1.26 冷启动候选仅私聊口径，未修改外部脚本；v1.1.30 基线同项 49/50），独立 `deal_monitor_v1126_checks.py` 2/2（0.216s）；旧③三种写法与 v1.1.30 基线逐项一致；默认值自检 `1.1.31` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。


**v1.1.30 外包装与赠品三项定向修复（A/B/C，零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-9"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保留 v1.1.29 外包装基础防护、v1.1.28 张数后缀与赠品抽数保护、v1.1.27 纸品张/抽保守校验、v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.30`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **A 外包装数量与实际下单件数**：`app/calculator.py` 在既有包/袋/盒/瓶/罐/卷/支与箱/提/组范围上支持阿拉伯、全角和中文数量（一/二/两/三至十、十几、几十），仅解析紧邻计量词的完整数量；标题与摘要分别提取主品包装、每箱/每件数及肯定购买指令后再关联，不跨字段拼数字，不使用赠品、其他 SKU、券、价格、层数或模型建议作乘数。`72包 3箱装` 错填 72×3、216×1、72×2、72×4 均返回 `quantity_conflict`（`outer_pack_double_count`）；标题/摘要分离或互换仍可识别；否定购买指令（无需/不要/不用/不是拍 N 件）不作肯定证据；明确总量、下单 1 件与每箱/每件证据分别核对，不因错误因子相抵而通过，也不以任意位置“每箱”直接豁免。显式“每箱24包×3箱”“每箱24包，拍3箱”“每件24包，拍3件”及真实下单件数正例保留；包装数量冲突在置信度/部分算价/价格记忆/异常低价警示前拦截。
- **B 后置与跨标点赠品**：纸品解析识别“正装湿巾80抽（赠品）”“湿巾80抽【赠品】”“赠正装湿巾；规格80抽”等后置标注与跨标点赠品，后置标注只移除对应赠品短语、不倒删主品；标点本身不证明切回主品，“正装”不恢复主品；遇明确主品标志（主品/主规格等）或可独立验证的主品描述时恢复提取。赠品抽数不能补齐主品抽数，只有主品 N张 时仍返回 `zhang_needs_verify`，张抽错填返回 `zhang_vs_chou_conflict`；保留张装/张包装/张左右、券张数、配送、层数算术与整箱总抽保护，不把赠品顺序变化变成全局拒绝。
- **C 同一主品范围**：外包装匹配、每箱/每件证据与购买指令统一从先去赠品后的主品文本提取，并沿用既有外包装适用品类，不把纸品层数等专有校验强加到非纸品。主品 24 包配赠品 8包3组装（8×3 恰等于 24）不再误报主品 `quantity_conflict`；赠品“每箱72包”或“拍3件”不能豁免主品错误的 72×3；纸品赠品包装数不进入主品数量校验。
- **版本与副作用**：`CALC_VERSION` 由 `p2.1-calc-8` 升为 `p2.1-calc-9`，新旧缓存键不同，`PROMPT_VERSION`、现有提示词与 `WECOM_FORMAT_VERSION` 不变，保留旧缓存不清库；`compute_price` 早拦截沿用 `quantity_conflict` / `zhang_needs_verify` / `zhang_vs_chou_conflict`，`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与可追踪原因，无行情、价格记忆观察、同款记忆、卡片、待发/去重、关注记录或三渠道通知副作用；`build_price_memory_observation` 与直接记忆入口（含 `calc=None`/传入 `calc`）、延迟提交与旧缓存错误 JSON 复用同一拒绝；手动记账仍拒绝且不落库。③保持暂缓（“每包共80抽”“80抽纸巾”“80抽/包，买1箱”与 v1.1.29 同为 `zhang_needs_verify`、0 标准单位）。
- **测试与验证**：新增 `tests/test_phase61.py` 11 项合成回归（A 中文/全角/跨字段/否定指令/矛盾口径/正例、B 后置与跨标点赠品/主品张抽风险、C 赠品包装范围/非纸品对照、③冻结、版本与缓存键、负例完整事务与预置记忆零增量、旧缓存错误 JSON、正例 72 包与带赠品 80 抽入账/通知路径）；本仓库全量 **641 项**（158.100s / OK）、clean-env **641 项**（146.166s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.797s）、`v112_checks` 25/25（4.735s）；`v116_checks` 50 项中 49 通过、1 项既有旧语义断言 `test_recovery_replay`（沿用 v1.1.26 冷启动候选仅私聊口径，未修改外部脚本；v1.1.29 基线同项 49/50），独立 `deal_monitor_v1126_checks.py` 2/2（0.672s）；③三种写法与 v1.1.29 基线逐项一致；默认值自检 `1.1.30` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。


**v1.1.29 外包装重复相乘防护与赠品“正装”误认修复（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-8"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保留 v1.1.28 张数后缀与赠品抽数保护、v1.1.27 纸品张/抽保守校验、v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.29`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **① 外包装重复相乘防护**：`app/calculator.py` 新增 `_outer_pack_conflict`，在置信度/规格/部分算价/价格比较之前识别 `包/袋/盒/瓶/罐/卷/支` 总数配合 `箱/提/组` 外包装及“3箱装/共3箱”描述时，模型 `packs×(buy 或 1)` 恰等于 `inner×outer` 的重复相乘；`100抽×72包 3箱装` 模型 72×3 或 216×1 返回 `quantity_conflict`（`outer_pack_double_count`），不落账不推送；显式“每箱/每提/每组 X”或明确拍/下单件数且 `packs=inner,buy=outer` 时正常通过（如 `100抽×24包 每箱24包 拍3箱`、明确每件 24 包拍 3 件仍为 7200 抽）；多品类包装单位适用，不改全局价格阈值；`app/price_memory.py` 直接记忆观察入口同样拒绝 `quantity_conflict`。
- **② 赠品“正装”误认修复**：`_PAPER_MAIN_RESUME_RE` 移除裸“正装”恢复词，`320张×24包，赠正装湿巾80抽` 与 `赠品为正装湿巾80抽` 均保持赠品归属，模型填 80 抽仍返回 `zhang_needs_verify`，赠品不得证明主品；v1.1.28 对“装/包装/左右”后缀与赠品抽/张/层/包隔离保留；③暂不处理（“每包共80抽”“80抽纸巾”“80抽/包，买1箱”与基线行为一致）。
- **提示词与版本**：`app/llm_parser.py` 规则 6 补充总包装数/外包装与每箱/每件口径，例示 `100抽×72包 3箱装，下单1件` 填 `packs_per_item=72`、`buy_quantity=1`（不得填 72×3 或 216×1），明确每箱 24 包拍 3 箱填 24×3，`每箱24包` 不能把总数 72 再乘 3；只有 N张/赠品/券等旧规则保留。`PROMPT_VERSION="p2.1-llm-20270101-7"`、`CALC_VERSION="p2.1-calc-8"` 递增并进入实际请求、缓存键、历史缓存、重试与补算，新旧缓存键不同，保留旧缓存不清库；`WECOM_FORMAT_VERSION="1"` 不变。
- **早拦截与副作用**：`compute_price` 在置信度/规格/部分算价/价格比较前返回 `quantity_conflict`；`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与专用原因，不生成通知、卡片、队列、价格记忆、行情或去重占位，不触发原帖补算绕行或关注直通；`persist_analysis_side_effects` 阻断并清空 `calc`，`build_price_memory_observation` 与直接记忆入口对 `quantity_conflict` 复用拒绝。正确 `100抽×72包 3箱装`（72×1）为 7200 抽/72 标准单位/6990 分/0.970833 元每100抽，正常入账且不触发该冷启动公开推送；正确 80 抽样本为 1920 抽/19.2 标准单位/2390 分/1.2447916667 元每100抽。
- **测试与验证**：新增 `tests/test_phase60.py` 4 项合成回归（外包装总数与显式倍乘、聚合数量拒绝与多品类包装单位、表格张数/赠品正装/正确80抽、直接记忆入口及事务零副作用）；本仓库全量 **630 项**（153.214s / OK）、clean-env **630 项**（144.498s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.188s）、`v112_checks` 25/25（4.063s）；`v116_checks` 50 项中 49 通过、1 项既有旧语义断言 `test_recovery_replay`（沿用 v1.1.26 冷启动候选仅私聊口径，未修改外部脚本；v1.1.28 基线同项 49/50），独立 `deal_monitor_v1126_checks.py` 2/2（0.166s）；③三种写法与基线逐项一致；默认值自检 `1.1.29` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。


**v1.1.28 纸品张数后缀与赠品抽数定向热修复（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-6"`、`CALC_VERSION="p2.1-calc-7"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保持 v1.1.27 纸品张/抽保守校验、v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.28`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **① 张数后缀不再豁免**：`app/calculator.py` 纸品解析移除 `_PAPER_ZHANG_SUFFIX_IGNORE_RE` 对“装 / 包装 / 左右”的豁免，保留券、卡等原有排除；仅有 N张 时无论模型填 N抽、80、留空或填张均返回 `zhang_needs_verify`；明确每包 K抽且模型错填 N 抽时返回 `zhang_vs_chou_conflict`，正确 K 抽仍走现有包装数量、层数与算术校验；“左右”不单独作为抽数证据；不改“每包共80抽”“80抽纸巾”“买1箱”的原有处理（③留待后续）。
- **② 赠品抽数不证明主品且不参与校验**：纸品解析按原始标题/摘要分字段识别赠、赠送、另送、加赠、附赠、下单送、赠品等明确赠送短语，覆盖品名插在中间、紧邻主品、空格、全角、冒号、括号及赠品自身包装；赠品内冒号/括号与逗号续写不解除归属，不误伤包邮配送、送达、领券或后续显式主品；赠品抽数、张数、层数、包数不进入主品校验，纸品 `_quantity_multiplier_conflict` 仅核对主品文本；边界不清且主品有张数疑点时保守返回 `zhang_needs_verify`，不因去掉赠品而丢失主品张数后放行；无张数疑点的正常路径保持原行为。
- **早拦截、账本与缓存**：`compute_price` 在既有进口门禁之后、置信度/规格/价格比较之前复用共享校验；`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与专用原因（`unpriceable:zhang_needs_verify...` 或 `zhang_vs_chou_conflict`），不生成通知、卡片、队列、价格记忆、行情或去重占位；`persist_analysis_side_effects` 阻断并清空 `calc`，`build_price_memory_observation` 对 `calc=None` 与传入 `calc` 复用同一校验。正确 80 抽仍按旧公式与门槛算价入账；`CALC_VERSION` 从 `p2.1-calc-6` 升为 `p2.1-calc-7`，`PROMPT_VERSION` 与 `WECOM_FORMAT_VERSION` 不变，不清旧缓存。
- **测试与验证**：新增 `tests/test_phase59.py` 11 项合成回归（张数后缀×三种模型、张抽冲突与正确 80 通过、赠品表格各行、赠品词形/全角/空格/括号/标题摘要互换/无分隔、赠品张层包与倍乘不泄漏、边界保守、配送/送达/领券/100抽/90抽360张/非纸品、完整事务零副作用与正例入账推送、旧缓存 JSON 与版本断言）；本仓库全量 **626 项**（149.619s / OK）、clean-env **626 项**（155.699s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.315s）、`v112_checks` 25/25（4.235s）；`v116_checks` 50 项中 49 通过、1 项既有旧语义断言 `test_recovery_replay`（沿用 v1.1.26 冷启动候选仅私聊口径，未修改外部脚本），独立 `deal_monitor_v1126_checks.py` 2/2（0.177s）；默认值自检 `1.1.28` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。


**v1.1.27 纸品“张 / 抽”保守纠错（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`PROMPT_VERSION="p2.1-llm-20270101-6"`、`CALC_VERSION="p2.1-calc-6"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保持 v1.1.26 冷启动公开限制与品牌冷却最低价口径、v1.1.25 普通规格警告禁用；版本统一 `1.1.27`（Dockerfile、Compose、`app/__init__.py`、启动日志/帮助与测试引用同步）。
- **纸品张/抽保守校验**：`app/calculator.py` 新增共享纯函数 `validate_paper_zhang_chou`，覆盖 `纸品-抽纸常规3层`、`纸品-抽纸加厚4层乳霜`、`纸品-湿厕纸`、`纸品-棉柔巾洗脸巾`、`纸品-厨房用纸`；仅以原始标题/摘要分别规范化全角数字、空白、常见乘号与括号，不跨字段拼接数字、不从模型证据引文或购买建议自证。明确主品 N张且无可靠每包 K抽时返回 `calc.ok=False`、`zhang_needs_verify`（包含只看张数、模型自猜 80/留空、N 不整除层数、仅整箱/整提总抽数、赠品/券张数/“元/100抽”干扰等）；张数与明确 K抽并存时须唯一、层数/算术口径一致、模型填 K 抽、包装数量一致才继续原校验；模型把 N 张填成 N 抽且 N≠K（或模型值与明确 K 冲突）返回 `zhang_vs_chou_conflict`；多组冲突、每提与每包混乘、层数矛盾一律保守拒绝；纯正常 `100抽×24包`（2400 抽）、`90抽360张×24包`（2160 抽）、`挂抽320抽`（320 抽）及卷纸/非纸品保持原语义；不新增阈值，不按品牌/价格/历史 ID 判断。
- **早拦截与副作用**：`compute_price` 在既有进口门禁之后、置信度/规格/部分算价/价格比较之前处理张抽风险；`pipeline.evaluate_analysis` 返回 `dropped_unpriceable` 与专用原因（`unpriceable:zhang_needs_verify...` 或 `zhang_vs_chou_conflict`），不生成通知、卡片、队列、价格记忆、行情或去重占位，不触发原帖补算绕行，不转独立关注直通；`persist_analysis_side_effects` 明确阻断并清空 `calc`，`price_memory.build_price_memory_observation` 对 `calc=None` 与传入 `calc` 的直接调用复用同一校验，防止读取模型原值；手动“记账”遇新原因不落个人账本并提示补充每包明确抽数；独立关注/雷达不调用该算价路径，保留原文提醒；其他品类正常缺重量同款降价路径与既有风控保持。
- **提示词与版本**：`app/llm_parser.py` 规则 6 明确区分张/抽/层/包数，例示 `4层320张×24包（80抽/包）` 填 `unit_spec_value=80`、`unit_spec_unit=抽`、`packs_per_item=24`、`buy_quantity=1`，只有 N张 时规格值及单位留空、不得按层数整除或整箱总抽数推算、模型自猜与冲突由 Python 拒绝；`PROMPT_VERSION` 与 `CALC_VERSION` 递增并进入实际请求、缓存键、自定义提示词后缀、历史缓存命中、重试与补算；保留既有缓存和历史，不清库，`WECOM_FORMAT_VERSION="1"` 不变。
- **测试与验证**：新增 `tests/test_phase58.py` 16 项合成回归（四关键样本、只张数/层数冲突/整箱总抽/赠品与券干扰/全角与重复/四类其他纸品/卷纸隔离、错误模型值 320 绝不形成 76.8 标准单位、正确 80 抽为 2390 分/19.2 标准单位/1.2447916667 元每100抽、预置更贵同款记忆下 `persist=True`/延迟提交/`calc=None` 记忆入口/旧缓存错误 JSON 零增量、主流程无通知/队列/卡片/关注直通/原帖补算、正面 80 抽正常入账与推送、非纸品缺重量同款降价保持、手动记账提示、提示词与版本键）。本仓库全量 **615 项**（152.043s / OK）、clean-env **615 项**（150.072s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.162s）、`v112_checks` 25/25（4.150s）；`v116_checks` 50 项中 49 通过、1 项旧语义断言 `test_recovery_replay` 仍按旧版期望冷启动候选生成公开副本（本版沿用 v1.1.26 仅留私聊；未修改外部检查脚本；独立 `deal_monitor_v1126_checks.py` 2/2（0.185s））；默认值自检 `1.1.27` 通过（38 内置全开/零自定义/冷却 0、`deepseek-flash`、上限 10、干跑与安全默认不变）；`selfcheck` 入站 200、坏 token 401；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.26 全品类冷启动公开限制与品牌冷却最低价口径（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、配置键、数据库迁移或阈值；保持管理员日报、独立关注、雷达、企微海报与 v1.1.25 普通规格警告禁用逻辑；版本统一 `1.1.26`（4 个业务文件 `app/benchmark.py`、`app/pipeline.py`、`app/main.py`、`app/db.py` 与版本/测试引用同步）。
- **冷启动公开限制**：`pipeline.cold_public_blocked` 仅作用于最终公开副本（TG 群/频道与企微），以最终补算结果、事件规则快照及未展示舍入的标准单价判定；`calc.ok` 为真、标准单价可得、同款与适用同类历史均不足 3 个完整日、存在匹配单位的有效 baseline 且标准单价大于或等于该线时，对 `price_drop` 或含 `cold_history_low` 的商品仅保留私聊候选，不生成群播/企微副本，事件原因记 `public_blocked=cold_baseline`；行情与价格记忆照常写入，私聊仍受其他门禁约束；成熟行情、无适用线、低于线、无法算标准价或非上述两类沿用原逻辑；加工肉缺专用线不借鲜肉线；不新增或修改阈值。
- **品牌冷却**：`check_brand_deal_cooldown` 以同主人、同品类、同规范品牌、同标准单位、纸品尺寸可比的窗口内最低有效单价为准，本次必须至少再降 5%（`current <= lowest * 0.95 + 1e-9`）才放行；包含有效待发与发送中占位，保留同键待发 `updated_lower` 更新与算错排除；该层同时约束私聊与公开渠道，窗口到期、关闭冷却、并发提交及事务复核沿用既有机制。
- **规则替代说明**：旧版“品牌近价 ±5% 容差/恰好 ±5% 放行”与“已证实同款真实降价优先豁免品牌层”口径已被本版替代；旧版说明仅作历史沿革，不再代表当前行为（下方 v1.1.14 历史章节中的旧近价规则已标注替代）。
- **测试与验证**：新增 `tests/test_phase57.py` 3 项回归（合成最终私聊/公开队列、无基准、等价边界、记忆降价与历史低价、成熟期、无规格、混合信号、单位换算、事务内外最低价、品牌冷却私聊与公开/更贵不同系列）；更新 `tests/test_phase46.py` 四组合成封面基准并修正旧 ±5% 边界断言；显式等待修正旧 `phase21` 异步用例及 `phase42` 假发送器协程（仅测试改动，无业务改动）；本仓库全量 **599 项**（`148.050`s / OK）、clean-env **599 项**（`149.791`s / OK），均无跳过、无 RuntimeWarning/DeprecationWarning；外部 `release_checks` 8/8（2.524s）、`v112_checks` 25/25（5.016s）；`v116_checks` 50 项中 49 通过、1 项旧语义断言 `test_recovery_replay` 仍期望冷启动候选生成公开副本（本版按 `public_blocked=cold_baseline` 仅保留私聊 1 条，未修改外部检查脚本；独立 `v1126` 边界检查 2/2 验证新语义）；`verify_categories.py` 对本仓库规则样例覆盖 38 个启用品类、45 组、1080 个公开门槛断言与 675 个品牌断言；`selfcheck` 与独立默认值自检 `1.1.26` 通过（保持干跑、`deepseek-flash`、每日上限 10、图片/月报/自动日报/关注群播关闭、企微五项留空、封面 `off` 200/2600、38 内置全开/零自定义/冷却 0、命令 23 项）；`config/rules.example.yaml` 字节保持；隐私扫描 `hits=[]`、`ok=true`。

﻿﻿**v1.1.25 仅关闭普通“⚠️ 规格不全”推送（零 Schema 变更，开源安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、开关、数据库迁移或清库，不改 `app/db.py`、`app/ops_report.py`、`app/price_memory.py`、配置解析与规则样例；版本统一 `1.1.25`。
- **停用普通规格不足通知**：计算失败保留 `dropped_unpriceable` 与原始原因，不再生成普通 `spec_warning` 通知、卡片快照、待发占位或私聊/群播/企微子任务，也不占普通警告冷却；保留价格观察、有效降价与补齐规格后的正常算价；`pipeline.evaluate_analysis` 仅保留原帖步骤补算候选标志，`main.py` 仅在存在通知时抓取备选图，`wecom.py` 仅允许神漏快照使用该队列 kind。
- **旧任务与神漏区分**：疑似神漏 `below_lower_bound` 与旧规格提醒共用队列名称，发前按持久化快照 `card_kind`/`tier=below_lower_bound` 判断；新版本领取旧规格任务后在发出前以 `spec_warning_disabled`（企微 `wecom_spec_warning_disabled`）取消，不按 kind 批量删除/取消；无快照或无可识别神漏快照的旧规格任务按普通提醒处理；私聊神漏仍正常发送，已发送记录与历史卡渲染保留。
- **测试与验证**：新增 `tests/test_phase56.py` 2 项回归（全部 12 种规格无效原因可审计无通知；旧三渠道与无快照历史规格任务发前取消、私聊神漏仍发）；既有相关断言同步更新并修正测试协程等待。本仓库全量 **596 项**（157.177s / OK）、clean-env **596 项**（153.506s / OK）、外部 `release_checks` 8/8（2.111s）、`v112_checks` 25/25（4.065s）、`v116_checks` 50/50（23.734s）全部通过；`selfcheck` 与独立默认值自检 `1.1.25` 通过（保持干跑、`deepseek-flash`、每日上限 10、图片/月报/自动日报/关注群播关闭、企微五项留空、封面 `off` 200/2600、38 内置全开/零自定义/冷却 0、命令 23 项）；隐私扫描 `hits=[]`、`ok=true`；`config/rules.example.yaml` 字节保持。模板安全默认不变。

**v1.1.24 管理员运行日报与 `/ops` 运行统计（零 Schema 变更，开源默认关闭自动日报）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖或数据库迁移，不改规则样例、提示词、算价、模型调用/输入、队列重试、商品消息样式、月报与侧车。`ENABLE_ADMIN_DAILY_REPORT` 在应用与开源 Compose 缺省 `false`；新增 `app/ops_report.py` 本地只读聚合、纯文本排版与调度，不调用模型、不发群播/企微。
- **自动日报**：北京时间每日 08:30 仅向正数 `TG_ALLOWED_CHAT_ID` 管理员私聊发送昨日自然日（`Asia/Shanghai` 左闭右开）汇总，零线报日显示零；08:30 后首次启动仅补昨日一次，不追补更早日期；先成功取数、组装并做完整长度校验，再以 `ops_daily:YYYY-MM-DD` 在 `alert_dedup` 短事务原子抢占，事务提交后才发网络请求；明确失败按有限退避并尊重 `Retry-After`，跨日不继续旧日；超时、进程崩溃或已受理待记录保留占位与脱敏告警且不盲重发；干跑/无有效管理员/TG 未就绪零发送且不占标记；手动查询不改标记。
- **手动 `/ops`**：`/ops` 查看今日截至当前统计与实时积压，`/ops yesterday` 查看昨日日报与当前积压；只读共享同一聚合；严格校验 `chat.type=="private"`、正数 `chat.id`、`from.id` 且无任何转发/自动转发/发送者频道字段，群聊、频道、非管理员、伪造身份静默拒绝，其他参数只回用法；不向广播、关注群播、企微或其他收件人发送；帮助与命令菜单新增 `ops`（共 23 项）。
- **六组统计口径**：A 按 `event_log.created_at` 与查询时最终 `decision` 分互斥桶（去重、规则与动态、门禁、非目标或非进口、无法核价、其他及 pending/processing/analyzed/额度跳过/其他），固定中文原因名不展示原始 reason；B 同一事件按北京时间 00–23 固定 24 桶一次分组后补零，今日未来小时“—”、当前小时未完标记且两列各自求和等于同口径总计；C 读取 `llm_usage.day/calls` 与有效上限（0 禁用语义）、`steal_daily_counts` 同目标日雷达评估/确认入队，`_reserve_llm_call_conn` 仅在成功预占由低于正上限达到上限时同事务原子写入 `ops_cap:YYYY-MM-DD`（保留首次、随回滚回滚，无第二连接/额外网络），旧日无标记显示“未知／部分覆盖”，`llm_cap_reached` 按 `processed_at` 归日取首次时间并另示处理时间未知；D 同一 `now` 跨日读取积压：pending/processing 与 `oldest_pending_event_sec`、待发/发送中与固定指待发队列的 `oldest_pending_sec`、过期仍待发只标注不自动清理；E 以管理员 TG 非广播主任务为统一基准，按既有 kind 映射普通/大漏/关注并计已发，包含无 `event_id` 关注巡检，排除企微/群播/运维/非商品，并存其他渠道独立任务时另标口径；F 按同一创建日商品队列行统计（含广播副本与无 `event_id` 巡检，企微一行多人只计一次），区分成功、明确失败、取消/过期、未决与部分受理/待确认/未知，成功率=成功/(成功+失败)、零分母“—”，并注明仅按本地记录、接口受理不代表已读。
- **三项定向修复**：R1 已核实详情步骤同时核对并保留原帖必要条件（`必须先领10元券，拍2瓶` 在详情空、仅写“拍2瓶”、完整两步三种情况均保留券与拍数各一次；覆盖初建快照、回填后快照、TG 群卡与企微最终可见文字；冲突、引流或超长仍拒绝，不恢复虚构步骤）；R2 `_extract_spec_tiers` 仅把组合装同规格的说明性单瓶描述视为同档（`两瓶合计95元，单瓶600ml` 与 `下单2瓶，合计实付95元，单瓶600ml，共1200ml` 均单档），保留共享起价歧义拒绝、同容量明确单卖不同报价分档且不忽略所有单件规格；R3 标题独立满足经典窄例外时允许摘要/正文复述同一主品（空、原样、加“好价”前缀），标题缺经典证据不得由摘要补足，混售非经典禁品仍拦且不放开父牌。
- **测试与验证**：新增 `tests/test_phase55.py` 12 项合成品牌/规则/固定时钟/临时库/假发送回归（日报与 `/ops` 权限、内容、隐私与长度；六组统计、24 桶合计、空日、当日未完、旧数据缺字段、额度原子标记/回滚/雷达/缓存/禁用；跨日积压、较老 sending、未来时间、空队列与锁忙；08:29/08:30、同日重启与并发、跨日、失败退避、不确定不重发、关闭/无管理员/无 TG/干跑零发送；R1–R3 正反例与关注 Webhook→队列→假发送）；本仓库全量 **594 项**（173.966s / OK）、clean-env **594 项**（173.346s / OK）、外部 `release_checks` 8/8（2.459s）、`v112_checks` 25/25（4.200s）、`v116_checks` 50/50（32.016s）全部通过；`selfcheck` 与独立默认值自检 `1.1.24` 通过（保持干跑、`deepseek-flash`、每日模型上限 10、图片/月报/自动日报/关注群播关闭、企微五项留空、封面 `off` 200/2600、38 内置全开/零自定义/冷却 0、命令 23 项）；隐私扫描 `hits=[]`、`ok=true`；候选镜像无网只读全量 **594 项**、外部 8/25/50 与 `--memory=256m --tmpfs /tmp:size=8m` 启动/规则/筛选冒烟通过；`config/rules.example.yaml` 字节保持。

**v1.1.23 四项定向修复（零 Schema 变更，开源示例与安全默认不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖或数据库迁移，不改提示词、算价公式、模型接口、缓存键、数据库事务/重试策略与通知样式，`config/rules.example.yaml` 字节不变；版本统一 `1.1.23`，同步 9 处运行时/打包版本与 12 处既有版本断言。
- **① 同档同阶段现金核对**：`validate_price_fields` 独立核对明确返前实付（不再依赖先识别单价），支持 `每瓶/元每瓶`、`两瓶实付`、`折后均价`、`合计实付` 等写法，识别组合装与单件并列、每瓶/每件包装换算、汇总容量/重复描述/赠品不算新档；返后净额只与明确返后价比较，保留正常舍入、合法返利现金/净额与已返后不重复扣减；首取、解析缓存、持久化前与步骤补算反证复用同一判定，拒绝沿用 `price_scope_conflict`/`price_spec_ambiguous`/`price_spec_conflict`，未确认多档起价在模型前拦截（关注/雷达不接走）。
- **② 去除虚构买法与必要条件保护**：移除无证放行“领券下单N件/下单N件”兼容分支；模型买法、亮点、推荐理由中的动作、件数、券额与适用范围须对应同一原文事实，错配时回退可核实原句或整句清除；明确“限新客/会员/地区”等资格与模型矛盾时整条不推，漏写限制在普通卡 TG/企微可见字段补回；`必须先领券，拍N件` 等前提与长文本截断保留必要条件或拒绝；`cards.py` 初建快照与 `main.py` 详情回填统一处理拒绝标记并同步最终 `how_to_buy`/`buy_steps_json`/口令来源；大漏拒绝沿用原路径释放占位且不增加成功推送数。
- **③ 引流内容过滤**：模型文字、标题/摘要/正文/Markdown 提取步骤与详情 `buy_steps` 在选用、回填、口令提取前复用现有安全语义；含加微信/加群/私聊/联系方式或未获准外链的整句/分句丢弃，不残留“加微信领券”或占位符；保留独立合法购买步骤、原帖入口、已准许直达链接与真实口令；必要条件被删无法安全展示/核价时拒绝；大漏原有 URL/联系方式安全拒绝保留。
- **④ 禁品识别收紧（沿用现有配置）**：修正主品/赠品拆分保留“送礼”宣传语；混售主品逐个判断，经典款例外仅适用于有明确冻品依据的该主品；冷冻生猪肉判定区分“适合包饺子/做肉饼用”等用途说明、成品水饺与“非冷冻/冷鲜”否定；不写死品牌、不扩名单、不改渠道开关。
- **测试与验证**：新增 `tests/test_phase54.py` 16 项合成品牌/独立规则回归（显式现金与组合装/混档/返利/5% 门槛、真实事务行情/观察/记忆与队列、购买步骤与资格/截断/回填、引流全渠道与口令、禁品正反例与关注 Webhook→队列→假发送端）；本仓库全量 **582 项**（151.771s / OK）、clean-env 582 项（142.501s / OK）；外部 `release_checks` 8/8（3.25s）、`v112_checks` 25/25（5.12s）、`v116_checks` 50/50（26.94s）均退出码 0；`selfcheck` 与独立默认值自检 `1.1.23` 通过（保留 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企微五项留空、封面 `off` 200/2600、38 内置全开/零自定义/冷却 0）；候选镜像无网只读全量 **582 项**（99.867s / OK）、外部 8/25/50 与 256 MiB/8 MiB 冒烟通过；开源隐私扫描 `hits=[]`、`ok=true`。

**v1.1.22 三项定向修复：报价/规格冲突前置拦截、购买步骤与限制的来源核验、可选全局商品排除（零 Schema 变更，开源示例默认关闭排除配置）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖或数据库迁移，不改提示词、算价公式、模型接口、缓存键、数据库事务/重试策略与通知样式，`config/rules.example.yaml` 字节不变；版本统一 `1.1.22`，同步 12 处版本断言。
- **① 价格与规格冲突前置拦截**：新增无数据库/网络/模型依赖的纯校验模块 `app/deal_validation.py`；仅按原文标题/摘要/原始价格字段与同帖可信步骤，按角色区分整单实付、每件/每包单价、券额、满减门槛、原价、返后价、限购/赠品数量；覆盖均摊价误当整单、起售价多档共用无唯一归属、选错明确规格/容量、返利重复扣减、首购/优惠阶段错用等冲突，返回 `price_scope_conflict`/`price_spec_ambiguous`/`price_spec_conflict` 并以 `dropped_unpriceable` 拒绝（calc 置空、三张价格表/商品卡/冷却/队列均无写入）。调用点覆盖 `pipeline.evaluate_analysis`（预览、缓存命中、持久化前后）、`persist_analysis_side_effects`、`price_memory.build_price_memory_observation`、`main.py` 后台/恢复与步骤补算反证、`prefilter.evaluate_gates` 及关注直通/巡检/大漏入口；普通显式反证不再回落到错价初判，合法换算与既有缺规格/纸品/上下界行为保留。
- **② 购买步骤、亮点与资格来源核验**：`steal_radar.validate_steal_model_output` 先执行原有类型/品牌/品名/数字/URL/联系方式/失效安全校验，再做语义金额与资格核验：金额/折扣/门槛/券值须与原文角色对应（数量/规格/时间/历史价中的同数字不能冒充当期价格），反向全民/无门槛承诺拒绝，模型漏写的新客/会员/地区等限制据原文补入可见字段；原文明确步骤优先复用，模型未证明的领券/会员/拍件/凑单/返卡等步骤整句清除，删除会掩盖必要条件时拒绝。`cards.py` 构建快照时同步清理 `how_to_buy`/`buy_steps_json` 与模型口令提取，`main.py` 原帖步骤回填不再回填模型文案，`wecom._desc_line5` 以最终步骤数组为准；长文本截断保护“仅限/不含/需拍”等关键限制。大漏拒绝时不调用 `confirm_steal_push`、不占成功入队额度并释放本次 claim，保留真实模型评估计数。
- **③ 可选全局商品排除与全渠道一致性**：`app/config.py` 增加可选顶层 `global_product_exclusions`（`terms` 列表、`series_only` 的类别/正名/父牌英文别名、`frozen_raw_pork` 布尔），严格拒绝未知字段/空词/规范化重复/字符串布尔/无效绑定，启动加载告警但不静默吞掉无效块，热重载在已启用后遇漏块、丢词、关冻结肉或改坏既有系列绑定时保留旧快照并报告失败；默认缺省关闭。单一纯函数按既有 NFKC/大小写/词边界/否定/主品赠品拆分/URL 清理判定，仅对通过既有正向绑定与禁词校验的既定经典系列保留窄例外，其他明确排除品牌/系列/冷冻生猪肉主品（不含成品、调理肉、冷链/冷鲜/配料表提及）拦截；实时/恢复在动态屏蔽与原始去重后以 `dropped_rule/global_product_excluded` 结束，并覆盖 `main.py`、`prefilter.py`、`db.ingest_webhook_deal`、`watches.py`（Webhook/巡检/超价后回调）、`steal_radar.py`（候选/榜单/详情前后/模型改名保护/确认入队）与 `notifications.py`（TG/企微首发、重试、广播及封面等待后实际发送前；基于事件/雷达 source/关注标题元数据，SQLite 锁忙或规则暂不可读只延后不误取消），不改队列列结构、消息格式或已受理确认保护。
- **测试与验证**：新增 `tests/test_phase53.py` 9 项合成品牌与合成规则回归，覆盖 A1–A8/B1–B6/C1–C6 的辅助函数、实际队列/账本/发送次数与配置热重载；公开库全量 **566 项**（136.866s / OK）、clean-env 566 项（143.995s / OK）、外部 `release_checks` 8/8（2.438s）、`v112_checks` 25/25（4.663s）、`v116_checks` 50/50（26.826s）均退出码 0；`selfcheck` 与独立默认值自检 `1.1.22` 通过，开源示例默认 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、WeCom 五项留空、封面 `off` 200/2600、38 内置全开/零自定义/冷却 0；隐私扫描 `hits=[]`、`ok=true`；候选镜像离线只读全量 566 项（97.654s / OK）及外部 8/25/50、`--memory=256m --tmpfs /tmp:size=8m` 启动/规则/筛选冒烟通过。公开示例不包含任何生产排除名单或私有部署信息，`global_product_exclusions` 默认未配置即不启用。

**v1.1.21 配置化系列绑定与主品门禁收紧（零 Schema 变更，开源示例默认继续安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体、256 MiB/只读根/8 MiB 临时目录与安全默认均不变；不新增依赖、不改价器/模型解析器/通知队列/TG/企微样式，`config/rules.example.yaml` 字节不变；版本统一 `1.1.21`，同步 12 处版本断言。
- **自定义品类可选 `series_bindings`**：支持 `child: {parent, required_title?}` 的独立配置校验（拒绝错误类型、空值、规范化重复、未知键、缺显式 `import_only: false` 或空白名单，保留旧配置无字段原语义，不把父品牌扩进全局白名单）；热重载在旧品类仍启用时拒绝漏掉绑定、改父品牌或漏写/改动必需标题，并保留旧快照。
- **阶段一与阶段二一致限制**：共用主商品/赠品拆分、规范化/否定/品牌边界判断与受限系列校验；目标品类仅在白名单、显式进口标记、主品类别与受限系列均满足时享受新豁免，赠品、摘要、模型字段、URL、倒序/跨品拼接、否定提及与未知/简称/公司后缀/平替品牌不能补足证据；纸品先查明确词，再查全数字+抽，最后卷数，仅主品确属非纸卷装词时豁免；第二阶段在直接匹配、子串/未知标题回退、算价和记忆之前拒绝，头部定级与即时/延迟账本写入复用同一标题校验，拒绝样本不写账本；不改模型字段、价格键或旧数据。
- **测试与验证**：新增 `tests/test_phase52.py` 17 项合成品牌与独立规则回归（配置/重载/启动回退、赠品与纸品、酸奶/冻品门禁与反例、独立第二阶段受限系列矩阵、头部定级、即时/延迟账本、冷启动单位价与本地 85% 对照）；公开库全量 557 项通过（138.864s / OK）、clean-env 557 项通过、外部检查 release 8/8（2.267s）、v112 25/25（4.219s）、v116 50/50（24.484s）均退出码 0，`selfcheck` 与独立默认值自检 `1.1.21` 通过；候选镜像 `--network none --read-only --tmpfs /tmp:size=320m` 离线全量 557 项（95.870s / OK）及外部 8/25/50 检查通过，`--memory=256m --tmpfs /tmp:size=8m` 启动/规则/筛选冒烟通过；隐私扫描 `hits=[]`、`ok=true`；开源示例默认（`DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企微五项留空、封面 `off` 200/2600、38 内置全开/零自定义）保持不变。

**v1.1.20 定向热修复：卡片附属写入容错、限流/永久失败结果补写、已受理确认防重发与重读计时（零 Schema 变更，开源示例默认继续安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体与安全默认均不变；不新增依赖、配置键或数据库迁移，不改模型、计价、匹配、去重、冷却、分级、静音、雷达、海报/图片资格与 TG 交互；仅做 v1.1.20 指定的 ①②③⑦，④旧领取者全链路、⑤企微动态名单、⑥发前过期/取消窗口按范围暂缓；版本统一 `1.1.20`，同步 12 处版本断言。
- **① 卡片附属写入容错**：`CardDeliveryService._send_text_card`/`deliver` 仅在 TG 明确成功后先调用同步受理回调（在附属写入前登记保护），再用短超时（连接 0.25s）独立更新卡片快照与媒体缓存并分别 best-effort 捕获非取消除外，失败仅脱敏告警，不改变成功结果、`message_id`/`file_id`，不重发图片或退回文字；正常快照、按钮与缓存写回保持；广播路径不变。
- **② 限流/永久失败结果不吞写回**：TG 与企微的限流、永久拒绝、过期/取消等 API 结果写回改用显式提交路径（维护预算 1.25s、短超时），一次计算终态或绝对 `next_retry_at`、重试次数与原因；锁超预算或非锁 I/O 失败时把待写结果登记到保护集合，由单一后台任务按原 `id + sending + version + claimed_at` 条件仅补写数据库，不重算等待、不重发；补写成功/目标状态已达才报告相应动作，条件失权则退出且不覆盖新状态；持续失败达到上限转入 `_unconfirmed_ids` 并告警。`app/db.py` 相应写回增加可选版本/领取条件与幂等识别（不新增表/列/索引）。
- **③ 已受理防重发**：TG/企微明确受理后在任何可取消数据库等待前同步登记确认记录、保护 ID 与唯一后台任务；前台以 shield 等待确认预算 2.0s，取消前台任务时传播 `CancelledError` 而后台继续确认；锁解除后写 `sent`（TG 保留本次已发单价冷却，企微不写 TG 冷却），前后台副作用至多一次；非锁 I/O 错误计数告警并保持隔离重试，不冒充锁忙、不直接重发；`aclose` 先取消后台任务再有界补写，保留未确认状态。
- **⑦ 重读与计时**：`_fetch_row_state_sync` 接受并实际使用调用方 `timeout`，补充读取 `retry_count`/`next_retry_at`，不再吞非锁异常；后台确认/补写及 `_sqlite_retry` 以单调时钟按增量累计 `wait_ms`，相同版本已 `sent` 识别为确认成功且副作用至多一次。
- **测试与验证**：新增 `tests/test_phase51.py` 5 项回归（TG/企微限流精确到点重试且不提前重发、卡片快照写入失败保持成功与冷却、照片缓存写入失败保留 `message_id`/`file_id` 且快照仍更新、正常卡片保存更新快照/缓存/按钮）；公开库全量 **540 项**通过（135.556s）、clean-env 540 项（134.736s）、专项 v1120 15/15、原 22/22、23/23、6/6、锁探针 30ms 观测 0.047s 无锁异常，外部 release 8/8、v112 25/25、v116 50/50；候选镜像离线只读全量 540 项（95.505s）及 v1120 15、22/23/6 专项、探针 0.032s 通过；selfcheck 与独立默认值自检 `1.1.20` 通过（保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企微五项留空、封面模式 `off`、日 200/月 2600、38 内置全开/零自定义）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.19 SQLite 锁竞争与投递一致性、图片资格/收件人收敛、封面与额度复核、海报单位与控制符、无状态 HTTPS 核验（零 Schema 变更，开源示例默认继续安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`、Pillow 13.0.0/二进制安装、文泉驿字体与安全默认均不变；不新增依赖、配置键或数据库迁移，不改模型、计价、匹配、去重、冷却、分级、静音、雷达与 TG 交互；版本统一 `1.1.19`，同步更新 12 处版本断言。
- **SQLite 锁竞争与恢复**：`NotificationDispatcher` 将清理、领取、到期查询、投递前状态读取、写回、重试、取消等 SQLite 事务移入有界工作线程（全局至多 2 个工作线程、每调度器串行锁、单次短等待约 0.08 秒、异步退避、维护预算约 1.25 秒、受理确认预算约 2.0 秒），仅在事务内开连接/提交/回滚/关闭；锁定分类仅按 SQLite BUSY/LOCKED 主/扩展错误码与名称/标准锁文案，磁盘/SQL/损坏等非锁错误保留真实处理；清理/过期/取消先做轻量只读预检、必要时分批。已受理后的 `sent` 写回遇锁只做数据库确认并保留领取凭证与保护集合，不再次调用发送接口；确认/延后任务有上限与告警，`aclose` 在关闭时安全收尾且不悬挂任务；`process_due(now=...)` 合成时钟语义保留，异步等待后按同一时钟重读，TG/企微发前做状态/有效期复核。诊断汇总仅含操作名、锁忙次数、等待耗时、重试、延后、待确认与恢复计数，不含用户、SQL 参数、原文或图链。
- **图片资格与收件人收敛**：新增共享纯解析器 `app/payload_parse.py`，入库与队列恢复对 JSON、JSON 字符串、嵌套对象、重复字段 URL 编码表单和纯文本保持一致；图片来源策略按最终选中 URL 区分 `upload`/`direct`/`blocked`，明确路径/文件名/查询参数/角色/合法代理内层的订单截图、支付凭证、收据、二维码、教程、私人截图等疑点拦截，无关通用图只按候选拒绝而不否决独立验证的原帖主图；缺证据旧行保留已验证直链/已固定合法地址兼容但不自动授予永久上传，明确风险 URL 直接拦截；当前事件+卡 ID 绑定的原帖主图与经单层可信代理解包后的等价官方主图视为同一图（不借用其他候选/宽泛域名）；实际下载校验真实宽高两边 ≥200 且宽高比 0.75–2.4 并在预算内尝试下一张。每次领取计算“队列快照 ∩ 当前合法配置 ∩ 客户端限制”的私有交集，之后在证据恢复、制图、预占、缓存/同图等待、异常恢复、令牌刷新与每次实际 POST 只做交集收缩；旧客户端不支持动态缩小名单时发送前主动阻断并按剩余目标安全重试；不改数据库收件快照。
- **封面决定、额度与提示词外文本**：保留封面决定条件写入与异常后重读确认，严格整数 `_cover_decided=1`；61 秒重试后在暂存字节过期时固定合法原链并只送达一次（不补抓）；实际发信与上传前在最后一次异步校验后复核最新规则、绑定、收件交集、领取身份、原始载荷、有效期与北京时间日月，上传前复核额度预占与复读一致性（`本次预占计数 ≤ 最新已用值 ≤ 当前上限`、同企业同周期，缺失/降低/损坏/跨期/降额拒绝新上传且不退款）；令牌过期后的上传重传独立预占；海报主价/右侧单价框/参考行统一严格单位校验，空值/占位符/未知/仅货币符号不展示，无效次要价格在默认与 `spec_validated` 渲染均隐藏，可靠总价保留；控制符/不可见/不支持符号不会把两侧数字拼成新数字，保留 `+ × ~ ≤ ≥ -` 等合法符号；内部 `POSTER_RENDER_REVISION` 更新隔离旧缓存，公开 9 字段与 1068×455 画布不变。
- **HTTPS 核验隔离与资源身份**：历史 `http://` 托管封面图片验证对每次核验创建无 Cookie/令牌/认证头/代理凭据的独立请求客户端，禁止重定向、仅 HTTPS、流式最多检查 64 KiB 前缀并在识别真实图片魔数后立即停止与关闭；大 `Content-Length`、缺长度、分片和超大首块可复验；原生 `https://` 上传结果不追加 GET；注入的离线 HTTP 传输以非关闭包装复用，不转移共享传输关闭所有权；保留 `WeComCoverRuntime`/空注入对象/共享缓存的同一实例身份与幂等关闭，不因 SQLite 工作线程创建第二套图缓存。
- **测试与验证**：新增 `tests/test_phase50.py` 30 项与 `tests/test_phase50_sqlite.py` 15 项，覆盖共享解析/重复表单与恢复、A01–A08 图片资格与真实尺寸、B01–B04 逐步收件人收敛及并发/清空重加/刷新/换绑/旧客户端、C01–C02 决定恢复与 61 秒原链、D01–D03/G01 预占复核与坏额度/并发、E01–E03 单位与控制符实际绘制、F01 无 Cookie 核验/传输所有权/原生 HTTPS、H01 实例身份，以及长于 5 秒锁恢复、并发唤醒与规则重载、迟到领取/取消/降价、短锁/超预算确认保护、待确认与回收相遇、非锁异常、任务取消/关闭、有界线程与重试、合成时钟及 ASGI 轻量请求/心跳延迟。公开库全量 **535 项**通过（134.768s / OK）、clean-env 535 项（134.133s / OK）、专项 22/22（2.227s）、23/23（2.429s）、6/6（7.365s）、锁探针 30 ms 定时器观测 0.047s 无锁异常，外部 release 8/8（2.186s）、v112 25/25（4.186s）、v116 50/50（24.063s）；候选镜像离线只读全量 535 项（94.330s / OK）及三套专项 22/23/6、探针 0.031s 通过；selfcheck 与独立默认值自检 `1.1.19` 通过（保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企微五项留空、封面模式 `off`、日 200/月 2600、38 内置全开/零自定义）；隐私扫描 `hits=[]`、`ok=true`。

**v1.1.18 图片外发资格前置、发送前收件人交集、封面决定异常自恢复与预占后复核、海报符号/单位完整性、流式 HTTPS 前缀核验、额度异常严格处理（零 Schema 变更，开源示例默认继续安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"` 与依赖/字体/安全默认均不变；不新增依赖、配置键或数据库迁移，不改模型、计价、商品匹配、去重、冷却、推送分级、静音、雷达与 TG 交互；版本统一 `1.1.18`，同步更新 12 处版本断言。
- **A 图片外发资格前置**：`RawDeal.image_provenance` 在教程过滤/去重/排序/截取 8 条前按原始候选记录来源、数量、教程/敏感/尺寸冲突/截断证据，仅内部使用且不进入 `model_dump()`/公开卡片/模型输入；按选中 URL 分别解析 `upload`/`direct`/`blocked`，不借用其他图片资格。教程加不明图、两张不明图、尺寸冲突、订单/私人截图、二维码等疑点或截断无法确认时仅发 `textcard`，无 `picurl`、不生成 `_poster_spec`、不暂存、不上传、不复用缓存（海报开关关闭时同样成立）；普通逛丢单图且无上传依据时仅保留合法原链 `news`、不生成规格/不上传；可信公开主图在 `poster_v2` 下允许制图，关闭时保留合法直链；旧队列/重启恢复从既有 `raw_payload` 走同一解析，确定未发的旧行安全转文字，存在外发风险时阻止并记录脱敏原因，不批量清队列。`fetch_webhook_image` 遇到标称方图实际解码为逛丢长图（高 > 宽×2）时跳过，并在同一时间预算、最多两次候选下载内继续尝试；`l.guangdiu.com` 精确识别/尺寸解析与 64 候选、深度 6、节点 512、单串 2048、输出 8 条边界保持；现有前 8 张教程、第 9 张标准主图仍只下载 1 次、上传 1 次、发送 1 条 `news`。
- **B 发送前最新授权**：每次真正调用 `/message/send` 前（取令牌、42001 刷新及全部异步业务校验完成后）重新读取当前调度器配置与绑定，按“队列原快照 ∩ 首次可发集合 ∩ 之前复核保留集合 ∩ 此刻允许集合”生成当次收件人；缩小时按剩余成员重建请求，清空/换绑/过期/失去领取权时停止，新加入者不会收到旧快照。生产 `WeComClient.send_card` 支持每请求独立的 `recipient_resolver` 回调并可在明确 40014/42001 后按新交集重发一次；旧客户端签名保持兼容，不通过捕获 `TypeError` 以旧参数试发。
- **C 封面决定异常自恢复**：移除普通异常后直接沿用旧 `meta` 发送的分支；异常时不发送未确认的旧消息，而是在同一领取身份下重读数据库，仅当 `status=sending`、`version/claimed_at/event_id/card_id/kind/expires_at` 与原始 `reply_markup_json` 一致、未过期、`_cover_decided` 为严格整数 `1`、`_poster_spec` 已移除、业务字段/绑定/收件快照/合法目标地址全部核实时才继续发送；无法确认时按既有条件重试或未确认退出。写入后异常、返回值异常、领取冲突、迟到 worker 均不覆盖新领取、不误标 `sent`、不重复上传已固定图；降价更新继续清除旧决定/规格并重建规格，进程重启/lost 内存字节时安全回退合法原链。
- **D 预占后复核**：每次 `/media/uploadimg` 异步预占额度返回后、紧贴实际 POST 前再次检查最新开关/上限/企业应用绑定/领取身份/原始载荷/有效期/收件交集/北京时间日月与单调截止；跨月、热降后已超新上限、额度不可确认、取消、换绑、过期、失领或收件人清空时不使用旧预占上传、不回退抢发；仅关闭海报时固定合法原链并正常发送一次；本次刚取得的最后一份额度可用（`used == cap` 不误拒）；预占保守不退款、最终复核不再次扣额，上传在途取消后响应回来也再次复核状态。
- **E 海报符号与单位完整性**：清洗、规格切分、校验、缩略及实际绘制统一保留或等义转换 `+ ＋ × ~ ～ - ≤ ≥ < >`，多次清洗幂等；无法显示的符号被移除时不会把左右数字拼成新数字。仅有单价且单位缺失/空白/清洗后为空/语义不明时隐藏该金额或放弃海报，不出现孤立 `¥3.49`；可靠总价仍保留，合法单价维持 `¥3.49/斤`；9 个公开规格字段与长度边界保持。`poster_cache_key` 加入内部 `POSTER_RENDER_REVISION` 隔离旧渲染结果，对外模板仍为 `v2`；旧规格若 `price_big` 为无语义裸金额则不重新制图，已固定图片不重传。
- **F 旧 HTTP 托管链接前缀核验**：历史 `http://` 托管地址仍先严格校验并构造等价 HTTPS，再走公网解析/TLS/无凭据/无重定向/不访问 HTTP 的流式 GET；至多读取 64 KiB 前缀，真实图片魔数识别后立即退出并关闭响应，不因完整 `Content-Length` 较大或单块超过 64 KiB 而拒绝，仍要求 HTTP 200、MIME 与魔数一致；保留 200 KiB 上传成品独立上限。
- **G 额度异常严格处理**：仅当期键不存在时默认 0；已存在行只接受有限、非负、整数取值的实际数字（兼容 SQLite REAL `0.0`/`1.0`），`NULL`、布尔、字符串、负数、小数、非有限数等均为异常；日/月任一异常即拒绝预占 `quota_uncertain`、事务不写任一键且不自动修坏账；`/healthz` 只读报告 `quota_known=false` 且顶层与嵌套用量为 `null`，正常新周期仍显示已知的 0。保留企业维度、北京时间、同事务同时加一、14/62 天清理、并发下最后一份额度语义。
- **H 保留注入的空对象**：`WeComCoverRuntime` 与 `NotificationDispatcher` 仅在传入对象为 `None` 时创建默认池/缓存；空暂存池、空缓存、两者同时传入、传入完整 runtime 与默认构造均保持同一实例，启动装配链共享同一 runtime/cache/inflight，重复关闭共享资源幂等且不创建第二套池。
- **测试与验证**：新增 `tests/test_phase49.py` 31 项，覆盖 A–H 全部 22 场景及多图/截断/旧队列、部分移除/换绑/新成员、异常恢复/重启/降价/领取冲突/迟到 worker、跨月/热降/最后一份/刷新前与上传在途取消、符号/单位/实际绘制文本/旧规格缓存、流式前缀各边界、日/月/双坏额度矩阵/并发/健康字段与空对象身份；两仓全量 **490 项**通过（开源 93.856s / OK、clean-env 93.189s / OK、候选镜像离线只读 57.334s / OK），原 22 项专项与外部 8/25/50 全通过，开源 selfcheck/默认值自检版本 `1.1.18` 通过，保持 `DRY_RUN=true`、`deepseek-flash`、每日 10 次、图片/月报/关注群播关闭、企业微信留空、`wecom_cover_mode: off`（200/2600）、38 内置全开/零自定义、冷却 0。

**v1.1.17 企微 news V2 左图右价海报封面、Webhook 多图优选与逛丢教程图过滤（零 Schema 变更，开源示例默认封面模式仍为 `off`）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"` 均不变；TG 私聊/群播的原文、按钮、排版、原图、价格与冷却/分类/购买/关注/雷达逻辑不变。依赖新增 `Pillow==13.0.0`（`--only-binary=Pillow`），Dockerfile 在 apt 步骤安装 `fonts-wqy-zenhei` 并保留非 root、只读根、256m、`/tmp:size=8m` 与原有启动方式，字体缺失或不可用不影响核心启动。两仓 `config/rules.example.yaml` 仅在末尾追加三键：`wecom_cover_mode: "off"`、`wecom_cover_daily_cap: 200`、`wecom_cover_monthly_cap: 2600`；模式严格接受 `off`/`poster_v2` 与 YAML 布尔 `False`（关闭），拒绝 `True`、数字、空值、未知值、越界/布尔限额与启用时漏配限额；日限 0–1000、月限 0–3000，0 保留且禁止新上传；启动宽松加载遇错误停止上传并告警，热重载拒绝已开启配置丢失模式键，失败保留旧快照并反馈实际生效模式。**Webhook 多图与公开边界**：新增无网络纯函数 `is_guangdiu_tutorial_image`/`order_webhook_image_urls`，仅对精确 `l.guangdiu.com` 解析路径/查询/参数值，有界百分号解码、大小写不敏感并匹配完整 `w/500/h/1500` 与 `w/800/h/800`（不误命中 `15000`、冲突/歧义不升级），已知教程图在 `_extract_image_urls` 与下载前剔除；原始候选至多扫描 64 个 URL、去重后按“官方非缩略图/逛丢标准 800 方图 → 其他合规非缩略图 → 缩略图”稳定排序并保留至多 8 条；`fetch_webhook_image` 最多尝试 2 个候选、共用预算，教程/长图跳过；TG 通用 Webhook 规则保持不变，企微直链白名单再拒绝教程图与 HTTP/用户信息/非法端口/无效主机，伪域不成为企微主图/上传源/海报缓存来源；私聊与群播复用 `product` TG 缓存前核对 `source_url` 与当前商品 URL 并排除教程图，`price` 角色与正常写回保持。**V2 海报规格与渲染**：新增纯模块 `app/wecom_poster.py`（`app/wecom.py` 导出 `build_wecom_poster_spec`/`validate_wecom_poster_spec` 等），规格严格 9 个字符串键 `tier_kind/badge/platform/price_big/unit_price/spec_left/spec_right/brand_title/ref_line` 且各 ≤120 字符，仅取公开快照字段，不读取 `personal_compare_json`/私有文本；价格只做显示不重算：现金总价标“实付”、未扣返才显示“返 ¥R · 折合 ¥Y”、已扣返/仅折合标“折合”、无重量降价按 `memory_compare_json.current_price_cents` 标“本次”、仅单价标 `¥X/单位`、`spec_warning` 无价标“规格待核对”，矛盾/非正/非有限/布尔/四舍五入为零或超长金额放弃海报并保留原消息。固定 `1068×455`、底色 `#F4F7FC`、顶部 6px 与四类徽章色 `#DC2626/#16A34A/#EA580C/#D97706`，左图卡 `(44,32,396,396)` 白底圆角描边、右区 `(466,32,558,396)` 内边距 28/有效宽 502，实测 `textbbox` 选择主价 90→44、单价 32→19 字号并满足 `主价宽 + 20 + 单价框宽 ≤ 502`，放不下隐藏单价框/长文按像素省略/仍不合格退原图；容器字体优先文泉驿并缓存路径+字号（≤64），过滤控制符/Emoji/无字形字符、箭头转 ASCII，保留 ¥/×/中文标点。源图严格 5B–2MiB、短边 ≥200、长边 ≤4096、总像素 ≤4,000,000、JPEG/PNG/WebP 真实头与 Pillow 复验一致、拒绝多帧/动画，EXIF 方向纠正后复检 `[0.75,2.4]`，透明调色板/alpha 白底合成全新 RGB；输出无 EXIF/ICC/XMP 的 baseline JPEG，`optimize=True`，先 q85 后 q78，超过 200 KiB 降级。**队列、渲染并发、缓存与上传**：外层 `_poster_spec` 只标记于开启且非干跑、允许发图、非低于下限且最终图核验通过的商品 `news`，不进入 `wecom` 内层；`_sync_wecom_row_tx` 插入/降价更新均重验规格、丢弃未知外层键、清除旧决策/托管图，所有未入队路径统一返回 `(None,None)`，提交返回真实队列/版本/卡/事件 ID；共享 `PendingCoverBytesStore` 以 `(queue_id,version,event_id,card_id,verified_picurl)` 五元组暂存原图字节（单条 5B–2MiB、总量 8MiB、单调 60 秒、线程安全 FIFO、取走释放），丢失/迟到/重启不补抓；`WeComCoverUrlCache` 进程内 LRU 256，键含企业/应用绑定、提供方、原图 SHA-256、规范化 9 字段、模板、画布与编码参数，不同地址同内容可命中、同址换图/同图变价失效，命中前重验托管 URL，同键并发 single-flight 且不共享领取状态/收件人；`WeComCoverRuntime` 专用单线程执行器非阻塞拿名额、`concurrent.futures.Future` 完成回调释放唯一名额、超时丢弃迟到结果、关闭清理。`_process_wecom_due` 保持原领取/规则/绑定/收件人/过期校验，单条 1 秒、每轮 2 秒预算，缺失/忙/熔断/超时/配额/编码失败回退原链；固定决策只 CAS 更新该行 `reply_markup_json` 并移除规格、写入整数 `1` 标记，重读核对身份/版本/领取/有效期/决策/绑定/字段一致才发送，固定行重试/重启/热关闭复用既定 `picurl`；新进程关闭态不生成规格/不暂存/不写配额，旧无规格行保持原样。上传复用 `WeComClient` 代理前缀与令牌，multipart `media`/`cover.jpg`/`image/jpeg`，仅接受 HTTP 200、合法 JSON、`errcode=0` 与严格托管 URL (`https://wework.qpic.cn/wwpic3az/…` 或 `https://p.qpic.cn/pic_wework/…`)，拒绝其他域/尾点/userinfo/异常端口/凭据查询/片段/异常路径；40014/42001 仅明确失效且预算足够时刷新并重传一次、每次 POST 前都调用 `pre_post_check` 预占额度并复核，429/45009/45033 限流、确定错误不重传、超时/中断/不明按可能已消耗；兼容历史 HTTP 返回时只构造 HTTPS 候选并经完整校验 + 独立 `trust_env=False`/无重定向/无凭据公网 DNS 验证（≤64KiB 实际图片头与类型），不请求 HTTP；连续 3 次上传失败或限流熔断 300 秒、成功复位、缓存命中/主动跳过不清失败。企业级额度用规范化企业 ID 的 SHA-256 前 24 位做指纹，`alert_dedup` 专属 `wecom_cover_day:<fp>:YYYY-MM-DD`/`wecom_cover_month:<fp>:YYYY-MM` 在同事务原子检查并同时预占，0/超限/提交失败/规则失效不上传且保守不退款，清理过期 14 天日键/62 天月键并排除当日/当月；`/healthz` 保持原 `wecom` 七键，另增顶层 `wecom_cover`（模式、日月用量/限额/已知标志、熔断、缓存命中、上传成功数及固定枚举降级原因计数，不泄露原图/URL/密钥/token/用户/企业指纹，读不到额度标未知）。**测试**：新增 `tests/test_phase48.py` 39 项覆盖选图/样式/资源/图片身份与缓存/数据库/发信/上传/配置预算/兼容性，并更新 11 处版本断言；全量 **459 项**（私库、开源、clean-env 与候选镜像只读离线一致）。开源默认保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企业微信留空、封面模式 off、38 内置全开/零自定义、严格品牌白名单与乳品仅进口关闭、大漏雷达默认关闭、近价冷却 0。

**v1.1.16 调味按重量算价、双单位自定义、停用品类与进口证据提示词（零 Schema 变更，示例默认安全不变）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"` 不变，`CALC_VERSION="p2.1-calc-5"`、`PROMPT_VERSION="p2.1-llm-20261230-5"`，`config/rules.example.yaml` 不变（38 内置全开、38 项默认基线原值，常规 3 层仍为 1.30）。`app/categories.py` 在原 6 种自定义单位模式后追加 `jin_or_liter`：`units=("g","kg","斤","ml","L")`、`labels=("元/斤","元/L")`、主 `label=元/斤`、`suffix=斤`、`default_range=(0.5,500.0)`，复用既有单位别名。`app/calculator.py` 内置 `调味` 保留 `ml/500→元/500ml`、`L×2` 容量口径，并新增 `g/500→元/斤`、`kg×2`、`斤` 原值的重量口径，规格显示总斤数，共用 `[0.2,300.0]` 范围；食用油与其他组不变。`jin_or_liter` 按输入单位复用既有重量/容量换算，重量输出元/斤、容量输出元/L，均以 Decimal 按单包规格×每件包数×购买件数各计一次，商品重量与容量不互转；`抽/颗/卷` 对双模式为 `unit_incompatible`，`件/个/片/包` 为 `missing_spec`，原 `jin` 模式对 ml/L 仍 `unit_incompatible`，`per_piece` 语义不变；整单、仅知单件价（展示级）与越界异常卡共用同一换算。`app/benchmark.py` 冷启动基线为调味开放 `元/500ml` 与 `元/斤`，自定义按注册模式标签取；选择顺序为显式 `品类|单位` > `品类` 单值 > 自定义 `baseline`，旧内置进口洗衣液单值 `元/斤` 仅除一次 2，新双单位 `元/L` 仅乘一次 2，非显式显式键取原值；布尔、非有限、非正与换算后溢出均拒绝；`classify_alert` 的 `None` 仍关闭此层而空字典保留自定义回退。同款历史、同类/头部同类统计、同款记忆、品牌近价冷却与价格记忆继续按标准单位及模式隔离，旧 `jin` 与新 `jin_or_liter` 重量记忆键分开但既有 `元/斤` 历史账本仍可查询，旧版内置调味有效整单记忆仍可走原降价路径。提示词更新第 6 条：食用油仍用 ml/L，酱油、生抽、老抽、蚝油、食醋按原文填 g/kg/斤 或 ml/L、不自行转换；新增 `normalize_disabled_categories`（处理空/单字符串/非迭代/生成器并过滤未知项、去重排序），停用自定义不再进入活跃列表，`import_only=false` 的活跃自定义品类明确覆盖基础第 2、8 条产地限制且不自动改写模型给出的进口标记，停用列表以 `【补充：已停用品类（严禁归入）】` 追加，统一 `_dynamic_prompt_suffix` 先活跃自定义后停用并按后缀哈希生成有效版本，版本与实际发送提示词一致；`disabled_categories` 兼容追加到 `build_messages`、`DeepSeekClient.build_request_body/analyze` 与 `call_deepseek_analyze`，适配器按目标参数能力透传且仅调用一次、`quota_check` 保留；`RuntimeRulesSnapshot` 追加 `disabled_categories`，在途事件的主分析、步骤补算、缓存/事件版本与最终评估统一使用入站快照，热重载只影响新事件；手动 `/buy` 记账仍允许已停用品类。**测试**：新增 `tests/test_phase47.py` 14 项（算价表与边界、历史/记忆隔离与旧记忆降价、冷启动基线矩阵与 `None`/空字典、自定双单位提示词与版本/缓存、适配器参数矩阵与真实客户端请求、快照/热重载/步骤补算、停用品类与手动记账等业务边界），并更新 15 处版本断言；全量测试 **420 项**。开源默认保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企业微信留空、38 内置全开/零自定义、严格品牌白名单与乳品仅进口关闭、大漏雷达默认关闭、近价冷却 0。

**v1.1.15 企微封面 WebP 兼容与 Webhook 京东/阿里直链图床白名单（零 Schema 变更，开源默认仍关闭图片/企微）：** 仍 20 张业务表、`notify_queue` 23 列、`alert_dedup` 3 列、23 个 `idx_*`；`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-4"`、`PROMPT_VERSION="p2.1-llm-20261229-4"` 不变；`config/rules.example.yaml` 不变。`image_dimensions_ok` 接受 JPEG/PNG/WebP 并继续要求宽高正有限整数且均 ≥200、宽高比 `[0.75, 2.4]`；`unwrap_trusted_wecom_image_url` 的直接与搜狗解包内层支持大小写不敏感 `.jpg/.jpeg/.png/.webp`（按路径判断，查询串不计入后缀），拒绝 GIF/SVG/ICO/TXT 等不支持的明确扩展并保留编码路径检查；既有允许且无扩展名的直链继续按下载内容校验，搜狗内层仍必须带受支持扩展名且仅限 `zdmimg.com` 及真实子域。`MediaFetcher._validate_strict_zdm_image_url` 下载前放行 `.webp` 且仍只允许 zdmimg 图床，`verify_wecom_cover_image` 的声明 Content-Type 与字节检测复用 `ALLOWED_IMAGE_TYPES`，声明与实际不一致、不可读/截断、GIF/SVG/ICO、超限/私网/重定向/超时等仍拒绝。仅在 `wecom_webhook_direct_image_allowed` 将 Webhook 直链白名单扩展为原有 `l.guangdiu.com`、`zdmimg.com`/真实子域外加 `360buyimg.com`、`alicdn.com` 及真实子域；`_is_zdm_image_host`、搜狗内层与原帖下载白名单不扩展，直链复用现有已合规下载对象不重复请求，伪域/未知域与搜狗内层指向京东/阿里仍降级 `textcard`，图片开关关闭/无图/低于下限/文字任务保留等行为不变。搜狗外层 JPEG 元数据不为内层 WebP 背书，最终 `picurl` 必须等于独立核验的内层直链；TG 主图 URL 与缓存键保持原值。不承诺所有微信客户端一定显示 WebP。**测试**：更新 `tests/test_phase42.py`（WebP 640×640 移入 `news` 正例，GIF 保留负例）与 `tests/test_phase46.py`（新增可解析 VP8/VP8L WebP 样本，更新解包/尺寸/严格核验矩阵，并新增真实主流程集成回归：JPEG 外层+WebP 内层/JPEG 命名包装 WebP、最终请求体 `picurl`、TG 缓存隔离；京东/阿里允许域名及根域直链只取一次、开关关闭零请求、伪造/未知域与搜狗内层指向京东/阿里降级，phase46 共 23 项）；全量测试 **406 项**。开源默认保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企业微信留空、38 内置品类全开/零自定义、严格品牌白名单与乳品仅进口关闭、大漏雷达默认关闭、近价冷却 0。

**已替代说明（v1.1.26）：** 下方 v1.1.14 历史章节中“品牌近价 ±5% 容差/恰好 ±5% 放行”和“已证实同款真实降价优先豁免品牌层”的旧口径已被 v1.1.26 替代；现行规则改为以窗口内最低有效单价为准、本次至少再降 5% 才放行，不再保留同款优先豁免。

**v1.1.14 官方原帖 HTTPS 升级、企微参考文案与备选封面验收、同品类同品牌近价冷却（零 Schema 变更，示例默认安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、23 个 `idx_*`，`WECOM_FORMAT_VERSION="1"`、`CALC_VERSION="p2.1-calc-4"`、`PROMPT_VERSION="p2.1-llm-20261229-4"` 不变。`config/rules.example.yaml` 仅新增顶层 `brand_deal_cooldown_minutes: 0`（只接受真正整数，布尔/浮点/字符串/空值拒绝，负值夹 0、超过 1440 夹 1440 并产生可见告警；缺省=关闭）。**官方原帖升级**：纯函数 `upgrade_trusted_official_https` 仅把 `http://new.xianbao.fun`、`http://www.smzdm.com`（大小写不敏感、无端口或 `:80`）升级为 HTTPS，拒绝用户信息、异常/空端口、尾点、伪域、空白控制字符、反斜杠、片段、根路径、`.`/`..` 及编码回退、敏感查询键、编码键、跳转键、超长或畸形输入；校验先于 strip/截断，失败返回原值；只改协议/主机小写/去默认端口，保留原路径与查询顺序/重复键/编码。用于可发布原帖时继续校验文章路径/ID（`/haodan/<id>.html`、`/weibo/<id>.html`、`/p/<id>/` 等）；`parse_xianbao_payload` 显式字段/嵌套/正文/Markdown 兜底、`xianbao_public` 排行/搜索/文章（超长整体弃用不截断）、`watches` 提取/群播/企微关注、`steal_radar.trusted_source_url`、TG 来源链接与 WeCom 卡片/关注卡全部覆盖；已合法 HTTPS 购买链优先、第三方 HTTP 与购买链不升级；严格 `validate_article_url`/`validate_wecom_url`/`validate_wecom_meta`/雷达卡仍拒绝 HTTP。旧 HTTP 值得买帖留下的 `url:<hash>` 旧身份在保留期内可由 `smzdm:<文章号>` 兼容核对（基线/已见/租约/评测配额/提交与关注已见），新写入仍用标准文章 ID；不猜任意 URL、不清空/批量改库。**企微文案**：冷启动行精确为 `▸ 冷启动参考：低于品类常识好价线 ¥X/单位（本地账本积累中）`，尺寸告警精确为 `⚠️ 原文未标抽纸尺寸，请点开确认大小`；保留预算优先级 `Line4 > Line2 > Line1 > Line3 > Line5`、显示顺序 1–5、512 UTF-8 字节上限，冷启动行放不下时整体省略，绝不截半截金额/单位/括号。**企微商品备选封面**：`unwrap_trusted_wecom_image_url` 纯无网络校验；仅允许 `img01.sogoucdn.com`–`img04.sogoucdn.com` 精确代理且查询恰有一个非空 `url`，解包后内层须为 `zdmimg.com` 或真实 `.zdmimg.com` 子域的 `.jpg/.jpeg/.png`（忽略大小写），拒绝嵌套/二次编码/WebP/伪域/敏感键/额外跳转，绝不回传代理地址；非代理直链经 `validate_wecom_url` 且剔 WebP/跳转。新增 Webhook 备选图仅允许直链 `l.guangdiu.com`、`zdmimg.com` 或真实 `.zdmimg.com` 子域（未知域名保持文字卡）；原有可信 SMZDM 直链主图兼容。`photo_enabled` 且原图与最终图各自 mime 为 JPG/PNG、宽高正有限整数且均 ≥200、宽高比在 `[0.75, 2.4]` 才发 `news`；最终 `picurl` 只能等于已核验直链。`MediaFetcher` 新路径独立缓存（不污染/挤掉 TG 缓存），同一直接 URL 已有合规下载凭据时复用不重复取图，代理/不同直链最多新增一次受限请求：严格公网 DNS（阻塞解析放到线程池）、不跟跳转、独立短超时与统一取图预算、2000 字符上限、流式累计字节上限、尺寸上限、实际类型/响应头一致/可读宽高；失败/超时/3xx/超大/私网/未知域/尺寸超限/明细图冲突均在该图片分支降级为 `textcard` 无 `picurl`，原文字任务保留；`DRY_RUN`、关图、企微禁用、无合法链接、低于下限均不新增取图，企微封面渲染/事务/重试不做网络请求。**同品类同品牌近价冷却**：新增 `RuleSet.brand_deal_cooldown_minutes`（启动/字典构建/严格重载共用解析），接入 `KNOWN_RULE_KEYS`/`_CRITICAL_KEYS`/严格类型校验/重载缺失保护（启用状态误删拒绝、显式 0 允许关闭）/`summarize_rules`/`/healthz.rules_info`/TG 重载消息与事件规则快照；清除快照/核对旧卡等均在事务外预判并跳过展示取图，`commit_event_outcome` 在 `BEGIN IMMEDIATE` 后以同一连接和专用时钟复核。仅作用于主人私聊主任务 `hot`/`normal`/`price_drop`，双方须有明确品类/品牌/标准单位/有限正标准单价且整单已知、非仅展示/非卷纸按卷展示；历史查 `notify_queue JOIN card_snapshots` 排除 `wrong_calc`、子任务、过期的 pending/sending 等，`sent` 按 `COALESCE(sent_at,created_at)`，`pending/sending` 需未过期且 `max(q.created_at, COALESCE(c.created_at,q.created_at))` 在窗口内；品牌用确认别名归一，空/未知品牌与两端明确不同尺码不参与，任一行满足 `prev*0.95+1e-9 < current < prev*1.05-1e-9` 即抑制（恰好 ±5% 与恰好到期放行）。优先级：先过原有 12h 同款冷却；再做最近一条同主人确切同款已送达且未标错、可比标准单价保护（`current <= last_same*0.95+1e-9` 放行品牌层，旧函数放行/他款高价不能冒充同款）；再判品牌近价，非空同键 `pending` 交由原 `_enqueue_tx`（不挡 `updated_lower`），`sending` 不豁免。最终命中返回 `queue_status="brand_cooldown"`、空主/子/企微任务，不写快照/占位/冷却/公开额度/心跳/关注与雷达已见，不推进关注直通；仍按原资格落盘行情/价格记忆/缓存并完结事件；旧卡撤销/失效/标错时事务恢复普通提交，并发双事件由事务只放行一个。**测试**：新增 `tests/test_phase46.py` 21 项覆盖官方升级/旧身份兼容、企微文案预算、合格与不合格封面（真实字节与模拟下载/缓存/TG 缓存隔离）、品牌近价矩阵/降价优先/队列时间/事务竞态与回滚/配置重载/健康与 TG 摘要；全量测试 **404 项**。开源默认保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企业微信留空、38 内置品类全开/零自定义、严格品牌白名单与乳品仅进口关闭、大漏雷达默认关闭、近价冷却 0。

**v1.1.13 大漏雷达、低于安全下限异常提示、规格单位门禁与卷纸总重归一（零 Schema 变更，示例默认全部安全关闭）：** 仍 20 张业务表、`notify_queue` 23 列、23 个 `idx_*`；`CALC_VERSION="p2.1-calc-4"`、`PROMPT_VERSION="p2.1-llm-20261229-4"`、`WECOM_FORMAT_VERSION="1"`。`config/rules.example.yaml` 新增安全默认配置：`require_spec_unit_in_gate: false`、`below_lower_bound_broadcast: false`、`below_lower_bound_daily_public_cap: 3`、`steal_radar`（`enabled:false`、`webhook_enabled:true`、`poll_interval_seconds:180`、`rank_limit:20`、`daily_eval_cap:120`、`daily_push_cap:15`、`broadcast_tg:false`、`broadcast_wecom:false`、`exclude_keywords:[]` 与默认触发/噪声词）；严格重载校验保护已启用的雷达开关/上限/词表/规格门禁/异常卡公开开关（显式关闭可写 `enabled:false`，非法或缺失的活跃配置拒载，越界整数收敛并告警）。算价器将 16 个高于 0.5 的安全下限统一降至 0.5（上限与自定义范围不变），新增 `out_of_range_side`/`computed_unit_price` 保留 `out_of_range` 原因与明细；识别标题 `规格×N` 与模型件数冲突（`quantity_conflict`，如 `250ml×24盒` 误填 96 盒）；卷纸整提总重（`2000g`/`2kg`/`4斤`）归一为一份重量按 `元/斤` 计算，单卷小克重缺卷数/混装/多重量/多提数等歧义拒绝；`non_import`/`out_of_range`/`quantity_conflict`/卷纸缺卷数不写价格记忆，卷纸不确定性仅过滤明确的缺卷数提示。低于安全下限的有限正数报价不再提示 `out_of_range` 入库，而是发独立私聊 `spec_warning` 警示卡：`⚠️ 疑似神漏｜请核对单位`、`折算约 ¥X/单位 · 低于安全下限`、`请核对原文总价和规格，本条未计入历史行情`，无购买按钮（仅反馈）、无购买回调/会话/记账，绝不写行情/价格记忆/实买；默认不公开群播/企微（`below_lower_bound_broadcast=false`，默认每日公开上限 3 条，同一事务限额，只取消该开关关闭时的 BLB 公开任务）。`require_spec_unit_in_gate` 作为最后一道门禁（默认关）：NFKC 并剥离 URL，识别小数/空格 `g/kg/ml/L`、`克/千克/公斤/斤/毫升/升/抽/颗/粒/卷`、中文数量与启用 `per_piece` 自定义品类的非下单计件单位（避免 `5G`/型号/URL 与 `下单1件/拍2件/买2个` 误判）。新增 `app/steal_radar.py` 大漏雷达：Webhook 仅在提交后把 `dropped_gate`（含 `missing_spec_unit`/`brand_not_in_whitelist`）交给有界队列（并发 2，不阻塞请求、无网络 await），分析后仅提交 `dropped_non_target`/`dropped_non_import`，动态黑名单/规则/去重丢弃不进入；候选须满足有效历史低价+价格或可信线报来源（好单/微博/本站）+触发词，过滤 URL/噪声/硬黑名单/动态/排除词；线报酷 `fetch_rank(act="yixiaoshi", limit=20, *, background=False)` 保持兼容并新增独立结果状态（ok/empty/skipped/rate_limited/malformed），`fetch_article` 严格数字 ID、10 次/分钟、6 秒、响应体上限与字段裁剪；基线键 `steal_baseline:yixiaoshi`/`steal_cutoff:yixiaoshi` 在首次、关闭再开启、超过 6 小时或 `rank_limit` 扩大时原子静默标记当前榜单已见，例行巡逻只更新时间；三态验活（dead/alive/no_votes_fresh/tech_error）结合文章 404/正文已黄/结束，死帖在模型与发送前均丢弃，技术错误不当作有效并受限重试；短 15 秒同文章跨渠道复用验活，发送前强制刷新。身份去重顺序为线报酷文章 ID → 值得买文章 ID → 去跟踪参数保留 SKU 的规范 URL → 归一标题；`steal_seen` 与 `steal_claim` 租约，`reserve_steal_eval` 单事务原子校验租约/未见过/开关/评测上限/推送上限/共享 `llm_usage` 并仅在放行时计费（每次重试各计一次，雷达耗尽不写全局通知标记）；最终 `confirm_steal_push` 单事务复核租约/时间/开关/动态与排除词/未见过/推送上限后写已见、推送计数与私聊/可选公开/企微任务并释放租约；真实入队后才由实际渠道结果做跨轨去重（日卡/关注成功标记已见，雷达不压制日卡）。模型统一走 `DeepSeekClient.complete_json(messages, *, quota_check=None)` 短提示（不可信外部数据警告、受限字段、严格 JSON 与原文证据/数字核验、禁止模型 URL/联系方式），源链接与直购链接均经严格校验（仅只读第一排 URL 按钮，无回调），TG 三种类型标题 `🚨 全品类大漏`/`⚠️ 疑似标错价`/`🎟 大额优惠券` 并用 `broadcast:steal_alert` 公开（默认关），企业微信独立 `wecom:steal_alert` 固定 textcard（标题≤128B、摘要≤512B、无额外字段、不与 `WATCH_BROADCAST_ENABLED` 绑定）与收件人只减不增；雷达任务 2 小时内有效且不写 `card_snapshots`、独立巡逻不写 `event_log`。调度器支持 `rules_getter`，在领取/返回/发送前/企微取令牌后复核最新规则、目标、队列版本与时间、内容和强制验活；按开关取消雷达任务/仅 BLB 公开任务；雷达成功只记通知成功不推进最近商品送达；解析可观测性排除 `steal_alert`；清理任务删除过期租约与 14 天前雷达键（保留基线/截止键并转义 LIKE 下划线）。开源默认保持 `DRY_RUN=true`、`deepseek-flash`、每日模型上限 10、图片/月报/关注群播关闭、企业微信留空、38 内置品类全开/零自定义；覆盖新增 `tests/test_phase45.py` 17 项，全量测试 **383 项**。

**v1.1.12 自定义正式品类、按品类白名单认定头部品牌、事件规则快照与主人私聊安全重载（零 Schema 变更，示例 `custom_categories: {}` 默认零自定义、38 个内置品类全开）：** `RuleSet` 新增独立 `custom_categories` 与 `custom_category_warnings`；每种自定义品类必须声明 `unit_mode`（`jin`/`liter`/`half_liter`/`per_100g_ml`/`per_100_draws`/`per_piece`）、可选正数区间/基线、`import_only`、`report_group`、`description`，严格校验名称（≤40 字符、保留名/非法字符/内置重名/重名/上限 50、`null/none/n/a/na` 拒绝）、区间/基线正有限非布尔与 fail-closed 的 `import_only`；非法新项跳过并告警，未知/跳过品类的品牌不参加门禁或头部判断。自定义算价独立按模式换算（500g=1斤、1kg=10×100g、1L=10×100ml；计件按最小规格×每件包装×下单件数各算一次），仅 `per_piece` 启用新增计件别名并复用于算价/记忆/购买匹配，不改变内置 `_unit_key`；自定义 `纸品-*`/`乳品-*`/`进口-*` 不继承内置前缀规则，`import_only=true` 强制复用成品原装进口核验并写入真实 `is_genuine_import`；自定义价格记忆仅接受单位/区间/进口均有效的报价，按单位模式隔离键，改单位或删品类不修改旧账。`prefilter.brand_field_matches_tokens` / `is_whitelisted_brand_for_category` 严格核验实际品牌字段，保留 `Tempo得宝`/`德亚Weidendorf` 等复合名与正向别名，拒绝 `平替维达`/`日清食品`/`平替ABC`/`a2平替`/数字拼接/ASCII 子串；`verified_brand_tier`、`classify_alert`、pipeline 同类查询与即时/延迟入账口径统一：当前合法品类白名单严格命中即按 `head`（模型填 `mainstream`/`other` 也可提级），`is_verified_head_brand` 仅对 38 个内置品类用内置组、自定义仅查自身白名单、未知非空品类拒绝，原始解析与缓存不改写；`cold_start_baseline_for` 支持自定义标准单位和显式 `品类|单位` > 品类 > 自定义 `baseline` 顺序。`build_system_prompt` 无自定义时与原 `SYSTEM_PROMPT` 逐字节相同，非空时末尾追加按品类键排序的稳定结构化说明（仅扩展枚举/目标判定/单位/进口取证，说明计件最小规格/包装/下单件数区别，`description` 为转义说明数据而非指令）；`effective_prompt_version` 取实际后缀 SHA-256 前 8 位为 `{PROMPT_VERSION}+c{8hex}`，只改区间/基线/报表组或 YAML 键序不变；`build_messages`/`DeepSeekClient` 支持可选 `custom_categories`，主分析/步骤补算/自然语言记账共用 `call_deepseek_analyze`（兼容旧测试替身，内部错误不重试不重复扣额）。Webhook 在前置门禁前读取一次不可变规则快照并随事件传播；解析缓存/主分析/补算/判级/异常回写/提交/关注直通共用该快照；同进程补扫使用入站快照，重启无快照时领取后取一次当前规则先复核前置门禁再花模型额度，不重走原始入站/去重/入账；关注轮询与定时月报传实时 getter（每轮/每报告只取一次，不因 getter 错误回退示例），月报按自定义 `report_group` 动态建组（固定 7 组先列、新组仅追加有成交并按名排序、同名合并、删除品类历史归“其他”且不进内置复购提醒）。`TelegramBot` 新增可选 `rules_getter`/`rules_warning_getter`/`reload_rules_fn`，状态/月报/记账各用一次当前快照且记账抽取与算价同配置；仅主人在私聊完整发送「重载规则」、`/reload` 或本机器人 `/reload@BotName` 可触发 `reload_runtime_rules(app)`（唯一键/顶层/关键字段校验、严格白名单非空、限制消失保护、应用级锁串行读取校验发布、失败保持原规则、成功清除旧回退告警；合法显式关闭/清空/删除生效，已用自定义时清空写 `custom_categories: {}`，新增坏项跳过告警），命令优先于编辑会话且不改会话；TG 结果转义、最多前 10 条告警并注明剩余、安全总长、不泄露内部词；命令菜单末尾为 `status, reload, ping` 共 22 项。完整保存 `config/rules.yaml` 后私聊发送 `重载规则`/`/reload` 即可热重载，失败回复「重载失败，继续使用原规则」；注册自定义品类不会绕过前置门禁（例如 `custom_categories` 定义 `纸品-定制湿巾` 并配白名单品牌时，`示例牌 定制湿巾 100抽 9.9元` 可通过前置门禁进入模型，而 `陌生牌 定制湿巾 120抽 9.9元` 仍被 `paper_untrusted_brand:120抽` 拦截）。全量测试扩至 **366 项**（新增 `tests/test_phase44.py` 26 项）。

**v1.1.11 配置驱动品类停用、按品类严格品牌白名单、纸品分桶与面粉智能豁免（零 Schema 变更，示例默认全关且 38 品类全开）：** `RuleSet` 新增 5 个可选字段 `disabled_categories`、`category_allowed_brands`、`category_blocked_terms`、`kitchen_paper_allowed_brands`、`strict_brand_whitelist`（示例全部为空/`false`，`dairy_import_only: false`，不预置任何个性化白名单；启动时未知品类键仅打印非致命 `WARNING`）。`app/prefilter.py` 新增统一品牌词匹配工具：`expand_allowed_brand_tokens` 对 `brand_aliases` 键名大小写不敏感且仅正向展开（从子品牌绝不反向拉入母品牌）；`brand_token_matches` / `any_brand_token_matches` 统一 NFKC + `casefold()` + 折叠空白，词内空格用 `\s+`，严禁 Unicode `\b`，仅对 ASCII 字母数字边缘加边界断言，正则以不可变 token `tuple` 做 `@functools.lru_cache` 缓存。`evaluate_gates` 增强：① `gate_blocklist` 的 `面包`/`吐司` 对烘焙面粉线索（面粉/面包粉/吐司粉/高筋粉/法粉/制粉/磨坊等或 `T45/T55/T65/T80/T110/T150`，不含裸词 `高筋`/`全麦`）豁免，`面包机`/`面包糠` 仍拦截；② 纸品门禁补齐 `厨房用纸` 并按厨房用纸/湿厕纸/棉柔巾洗脸巾/云柔巾乳霜纸子桶合并白名单；③ 最末新增 `strict_brand_whitelist` 总门禁，仅 `True` 且汇总白名单非空时启用，剥离 URL/裸短链后在标题+摘要匹配任一白名单品牌，否则 `brand_not_in_whitelist`（关注直通车不受影响）。`evaluate_analysis(..., rules=None)` 在算价/记忆/账本/通知前执行 `disabled_categories` → `category_blocked_terms`（仅标题+系列，支持否定前缀豁免，不扫 summary 面包屑）→ `category_allowed_brands`（正向别名展开、未知品牌仅回退标题、支持中英文复合品牌与缩写、拒绝 `日清食品`/`平替维达` 等杂牌），`main.py` 主分析与步骤补算均透传 `rules`，解析缓存命中同样生效。`app/benchmark.py` 补齐烘焙面粉/调味/早餐头部品牌与中英文别名并支持复合输出识别；`app/reports.py` 月报补货提醒跳过已停用品类。全量测试扩至 **340 项**（新增 `tests/test_phase43.py` 19 项）。

**v1.1.10 企微卡片多行美化与公开参考行情（零 Schema 变更，`WECOM_FORMAT_VERSION="1"` 不变）：** 商品卡标题按类型增加徽章：`🔥 破底漏价｜品名`、`🟢 常规好价｜品名`、`🟢 降价提醒｜品名`、`⚠️ 规格不全｜品名`，未知类型回退 `{单价} {品名}`；显式 `spec`、`card_kind=spec_warning`、`tier∈{spec,spec_warning}` 统一归为 `spec_warning`，并继续严格排除 `price_reference`。正文改为安全保留 `\n` 的 5 行结构化纯文本（仅单字段调用清洗函数、不对拼装多行二次清洗、逐行截断）：Line1 平台 · 规格；Line2 价格（规格不全省略；返卡分支用 `effective_total_cents` 防重复扣返卡；其他分支写实付/单价并附积分或返卡说明且绝不出现 `¥0.00`/不捏造扣减；无克重 `price_drop` 写 `本次 ¥X`）；Line3 公开参考行情按 `price_drop` 同款上次见过记忆 → 本地 90 天均价（`local_days≥3` 且 `median_unit>0`）→ 同品类 90 天均价（`cohort_days≥3` 且 `cohort_median_unit>0`）→ 品类常识好价线严格只取首项；Line4 必显警示（调理拼接肉/未标抽纸尺寸/规格到手价证据不足/限区）以 `\n` 连接；Line5 `▸ 怎么买：` 买法步骤。严格 512 UTF-8 字节预算：预截平台 ≤36B、规格 ≤96B、返卡文字 ≤48B、限区 ≤100B，优先级 `Line4 > Line2 > Line1 > Line3 > Line5`（`\n` 计 1 字节）；Line5 前缀占 16B，剩余正文不足 9B 时整行省略，绝不留下悬空前缀或截断 UTF-8。`main.py` 将 `outcome.benchmark` 传入卡片构建用于本地参考行情；零 Schema 变更（仍 20 表、`notify_queue` 23 列、23 索引不变）。

**v1.1.9 企业微信自建应用通知（可选，默认关闭，零 Schema 变更）：** 新增独立企业微信自建应用出站通道，保留全部 TG 功能，不新增公共回调、不新增/修改任何表列或索引（继续 20 张业务表、`notify_queue` 23 列与 23 个 `idx_*` 索引）。五项配置 `WECOM_CORP_ID`、`WECOM_AGENT_ID`、`WECOM_SECRET`、`WECOM_TO_USERS`、`WECOM_PROXY_URL` 全部留空默认关闭且仅注入核心服务；严格校验企业标识（拒绝占位符）、正整数 AgentID、独立 Secret（不输出/不入队/不入日志）、逗号分隔 UserID（严格字符集、大小写不敏感去重、最多 1000 人、任一非法整体禁用）与可信 HTTPS 反代（保留路径前缀、去尾斜杠、拒绝 HTTP/非法端口/用户信息/查询片段/空白控制字符，非法禁用不回退）。独立 `httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=10.0)` 只调用固定 `GET /cgi-bin/gettoken` 与 `POST /cgi-bin/message/send`，应用级令牌缓存使用单调时钟+异步锁+锁内二次核验，到期前最多 300 秒刷新（短有效期缩小提前量）；仅发送端 `40014/42001` 失效旧令牌并最多补发一次，`40001` 直接终止，永久/限流/临时/受理不明错误分类与 60/180/300 秒退避（最多两小时，429 不早于 `Retry-After`），两种消息固定 `enable_duplicate_check=1`、`duplicate_check_interval=7200`。商品卡按公开快照重建纯文本（无 TG HTML/键盘/个人实买对比/个人史低/关注前缀/回调），仅 `hot/normal/price_drop/spec_warning` 与公开关注卡进入企微；公开 HTTPS 链接/图片 URL ≤2048 字节，标题/摘要 ≤128/512 UTF-8 字节；仅开图且可信 SMZDM `product_image` 为 JPG/PNG（v1.1.15 起亦支持 WebP）、URL 匹配时发 `news`（单篇 `articles`），Webhook 备选图/未知用途/GIF/SVG/ICO 等不支持扩展/订单截图/`detail_image_url`/无图/关图发 `textcard`（按钮“查看详情”）。`commit_event_outcome` 同事务同步独立子任务并返回 `wecom_queue_id`，`chat_id=0`、`dedup_key=NULL`、不写 TG 冷却/占位；`updated_lower` 同步替换待发子项且收件人只减不增；SQL 领取前按渠道过滤、TG 与企微独立异步循环、严格 `id+sending+version+claimed_at` 回写、`record_wrong_calc` 关联取消、`wecom:watch_alert` 覆盖关注全部路径并受 `WATCH_BROADCAST_ENABLED`（同时作用于 TG 群公开正文与企微关注公开卡）控制；支持停发 CLI 回退。`DRY_RUN=true` 不取令牌/不发送/不新增任务并清理旧企微任务；错误输出仅固定原因/数字码/数量/任务号，`redact_wecom_secrets`/日志 Formatter 覆盖原始/编码/查询参数/异常堆栈；健康与状态只显示脱敏摘要（配置/半配置/就绪/允许发送/人数/自定义反代/原因）。新增 `tests/test_phase42.py` 26 项，全量测试 **316 项**。

**v1.1.8 最终收官版本：** 新增纯牛奶/酸奶「严格仅收原装进口」两阶段门禁（`config/rules.example.yaml` 默认 `dairy_import_only: false`；生产部署可按需在 `rules.yaml` 设为 `true`，可用 `DAIRY_IMPORT_ONLY=true/false` 覆盖；先由 `app/prefilter.py` 在开启时拦截国产乳品品牌并豁免面包/吐司/餐包/欧包/可颂/牛角包/手撕包/贝果/馒头/花卷/包子/手抓饼/汤圆等烘焙面点，再剔除「进口奶源/澳洲奶源/新西兰奶源/欧洲奶源/荷兰奶源/国外奶源/海外奶源/进口菌种」弱营销词后仅放行进口品牌或强进口线索；Stage 2 在 `calculator.py` / `pipeline.py` 对 `乳品-*` 执行原装进口证据校验，弱词或国产代工一律判 `non_import`；提示词同步覆盖 `进口-*` 与 `乳品-*`，手动 `记账` 保持不受阻）。线报酷原生 Webhook 新增 `images: []` 合规备选图源（`RawDeal.images` 最多 8 个去空白 URL，不改变指纹与发给模型的 6 字段 payload；独立 `validate_webhook_image_url` 强制 HTTPS/443/无 userinfo/长度与路径校验、拒绝字面 IP/localhost/单标签及 `.local/.internal/.lan/.home.arpa`，DNS 解析失败或任一非公网 IP 一律拒绝；`MediaFetcher.fetch_webhook_image` 优先非缩略图、最多尝试 2 张、统一 2.5s 预算；仅在主流程值得买取图无果且 `images` 非空时启用，`wb:` 前缀归属 `webhook` 媒体缓存并支持群广播复用 `file_id`）。一次性补齐全部 13 项策略项（关注群播底层默认仅私聊且 `enqueue_watch_alert` 显式参数兼容、搜索词/品牌组匹配过滤无关结果、引号与科技型号数字保护、调理肉禁止回退原切冷启动线、拒绝/0/独立 0 否定词、查价按品类/单位/加工状态分组、按品类核实头部品牌并降级虚构头部、二层同类存在时旧冷启动信号退场、共识/行情缓存期限与容量清扫、`watch_seen` 增加 `last_seen_at/last_price_cents/notified_at` 支持持续可见旧帖不复活与跨上限提醒一次、默认返回全部待处理并启动时 200/并发 4 分页调度加定期补扫）。新增安全门禁词并豁免空气炸锅食材标题；清理 5 个母品牌下重复子品牌别名（保留 7 个独立顶级键，子品牌标题不再与母品牌双命中）；`HELP_TEXT` 与双仓文档同步更新。

**v1.1.7 核心可靠性与一致性修复：** 关注提醒默认仅私聊，新增 `WATCH_BROADCAST_ENABLED`（默认 `false`，仅核心读取；开启后群内发送独立公开正文，仅含公开标题/可信价格/来源与链接、只留第 1 排只读链接按钮，绝不含关注词、个人上限价、取消按钮或私人比较）；退订会在同一事务内取消该关注尚未发送的私聊/群任务，入队与发送前均复核关注存在、版本与当前上限价。建词基线改为 `pending → ready` 状态机：新建关注仅在搜索完整成功后同事务写入已见并转 `ready`，超时/429/被限流器跳过保持 `pending`，期间巡逻只静默补做基线、Webhook 不直通旧帖。双通道去重改为 URL 优先的统一身份键（线报酷 `xianbao:<id>`、值得买 `smzdm:<id>`、其余 URL 去除已知跟踪参数后归一化），`watch_seen` 占位与入队/计数同事务提交，队列写失败可重试；标题价格提取优先结构化实付并排除券额、满减、返利和块装数量，冲突时有上限不放行；巡逻按最近检查时间公平轮转 20 个词，后台限额跳过时中止本轮且不推进被跳过词/基线。无卡关注消息使用共享 Telegram 响应分类（403/400 chat not found 终态、400 迁移只提示本人、429 严守 `retry_after`）；关注提醒每次发送前（含 Webhook 即时任务）核验可信线报酷文章 ID 的社区失效共识。事件落盘改为单一 `BEGIN IMMEDIATE` 事务：行情、价格观察、关注已见/直通入队、卡片快照、通知队列与 `event_log=done` 原子提交，失败整事务回滚保持可重试；新增可空 `price_history.event_id` 部分唯一索引与 `price_memory_observations(event_id)` 幂等防重。`card_snapshots` 补回 `comparison_source`、`cold_baseline_unit`、`cohort_days`、`cohort_median_unit`、`size_missing_warning` 五个参考字段，SQLite 回读后的图片/文字与私聊/群投递均保留冷启动参考、同类参考与缺尺码提醒。个人同系列参考隔离加工状态与标准单位；`奶酪面包`/`奶酪吐司` 门禁豁免而 `奶酪棒` 仍拦截。

**v1.1.6 品类与主流品牌库扩容：** 新增 10 个受控细分品类（冻肉/半成品肉类 7 类：鸡翅中鸡爪、鸡腿鸡胸翅根、炸鸡翅鸡块鸡米花、烤肠培根肉制品、牛肉卷肥牛牛腩、牛腱子、羊肉卷羊排，统一按 `元/斤`；乳品 3 类：常规纯牛奶、高端纯奶低温奶按 `元/L`，酸奶按 `元/斤` 或 `元/500ml`），受控品类由 28 增至 38，并配置各自物理合理区间与冷启动参考线（共 38 项，随 `rules.example.yaml` 一并提供）。扩充主流品牌/别名（肉品/乳品/面点/米面油/调味等）及进口洗护/牙膏白名单，明确不把「金典」全局映射到乳品品牌（避免误伤大米）；`五粱红` 作为大米品牌规范名，`五梁红` 仅作别名归一。新增非目标乳饮/乳制品门禁（含乳饮料、乳酸菌饮料、调制乳、婴幼儿配方奶粉、奶酪棒、奶茶粉、吸管杯、奶瓶等，否定前缀仍生效）。对红肉中标题/摘要/模型标记「调理/拼接/合成/重组」的商品自动打 `调理拼接肉` 风险标签，在卡片/通知明确提示非原切，并在严格账本基准、同类参考、同款价格记忆与实买基准中与原切肉隔离，避免拉低原切参考。月报新增「生鲜冻肉」「乳品」两个分组；`PROMPT_VERSION` 与 `CALC_VERSION` 递增以刷新解析缓存。

**v1.1.5 随手关注盯货（`关注` / `关注列表` / `取消关注`）：** 新增 `关注 <关键词> [上限价]`（`/watch`，如 `关注 咖啡豆 50`、`关注 牛奶 35元`）、`关注列表`（`/watches`）、`取消关注 <关键词|编号>`（`/unwatch`）三组中文直发/斜杠命令，并同步注册 Telegram 菜单。新增关注时静默同步一次当前搜索结果作为已见基线（不推送旧帖，确认回复附最新 1 条参考）；后台轻量巡逻默认每 300 秒（`WATCH_POLL_INTERVAL_SECONDS` 可配，最小 60 秒，无关注词时零请求）逐词搜索并保持词间 ≥1.5 秒、复用公开搜索限流与 429 退避；Webhook 入站中非目标/门禁前条目命中关注词走直通车，而已由主流程正常触发商品卡的条目只记已见、不重复双发。关注提醒为 `watch_alert`（2 小时过期，去重保留 14 天，最多 20 个关注词，支持 `dynamic_blocklist`/硬黑名单否定前缀/上限价/明确失效共识过滤），绝不写入 `price_history`、`purchase_history` 或月报。私聊卡片有 `[直达购买 ↗]`+`[看原文 ↗]`（或通栏 `[去原文看看 ↗]`）与第 2 排 `[🔕 取消关注]` 一键退订（仅本人可点）；配置 `TG_BROADCAST_CHAT_IDS` 时同步发送独立 `broadcast:watch_alert` 群广播队列项，群版卡片仅保留第 1 排链接按钮、完全移除取消关注按钮，群内仍保持只读零控制权。

**v1.1.4 冷启动好价召回优化：** 新增三层比价（精确同款本地账本 ≥3 天沿用原严格逻辑；不足 3 天时头部品牌可降级到同细分品类+同档次+同标准单位/同纸品尺码层数的本地日低中位数，≥15% 折扣触发 `🟢 常规好价` 并展示「同类参考」；本地两层均不足 3 天且调用方传入 `cold_start_baselines` 时，用受控细分品类的保守常识阈值兜底，仅严格低于阈值才触发 `🟢 常规好价`）。冷启动参考线默认不参与普通调用，本地满 3 天自动退场；仅触发常规好价，绝不升级破底、不宣称新低，也不把阈值本身写入 `price_history`。缺尺码头部抽纸仅在严格低于对应常识阈值时放行，卡片附注「⚠️ 原文未标抽纸尺寸，请点开确认大小」，仍不与 S/M/L 码混比。DeepSeek 提示词版本递增：仅含标题与类目摘要的导购条目，标题已明确品牌/单包规格/件数与标价且无隐藏门槛时可判 `parse_confidence: high`。

**v1.1.3 稳定性修复（终审回归）：** 群广播目标移除后会立即取消旧群待发/重试任务（保留取消原因），投递采用原子领取最新版本并核对领取版本后写冷却，群卡随私聊降价同步替换；Telegram 403/400 找不到群/群迁移直接终态、429 严格遵守 `Retry-After` 且不立即图转文；评估与落盘分离（补算仅写最终版本一次，被拒不写），`price_memory_observations` 支持「算错了」软删错误观察并重建最近/最低有效价与撤销错误冷却；抽纸记忆/月报/严格行情统一尺寸+层数；限区判断按分句匹配。新增可选开关 `BROADCAST_PREFER_PRODUCT_PHOTO`（默认 `false` 复用主卡首图；`true` 时群仅尝试公开商品主图）。

**v1.1.2 新增可选「纯净好价群广播（`TG_BROADCAST_CHAT_IDS`）」：**

- **仅商品卡进群**：只广播商品好价 / 破底漏价 / 降价提醒 / 规格不全提醒卡片；启动通知、心跳告警、LLM 熔断告警、月报、个人命令回复与记账确认卡**绝不进群**。
- **强制脱敏**：群广播模式不渲染个人实买对比行，也不显示个人实买史低标签；按钮只保留第 1 排 `[直达购买 ↗]`（`style=primary`）+ `[看原文 ↗]`，无直达链时为通栏 `[去值得买看原文 ↗]` / `[去线报看原文 ↗]`，完全没有 `[🛒 我买了] / [🚫 买不到] / [❌ 算错了]` 第 2 排。
- **独立广播队列**：主卡入队时在同一事务内为每个目标群生成独立 `notify_queue` 项（共享 2 小时过期防积压），优先复用主卡缓存的 `media_cache.telegram_file_id` 秒发不重复拉图；某个群失败/被踢只影响该群自己的队列项，不影响私聊送达、12h 冷却或账本。
- **群内只读 + 本人 `/chatid`**：群内其他任何人的消息、命令、按钮回调静默忽略；只有 `TG_ALLOWED_CHAT_ID` 本人在 `group/supergroup` 发 `/chatid`（兼容 `/chatid@机器人名`）时，Bot 不在群里回复，而是私聊发送群标题、数字 `chat_id` 和 `.env` 中 `TG_BROADCAST_CHAT_IDS` 的填写提示。
- `TG_BROADCAST_CHAT_IDS` 为逗号分隔数字 ID（支持负整数如 `-1001234567890`），默认空字符串不启用；无效项忽略并写告警日志。

**v1.1.1 新增两项体验升级：**

- **同款产品价格记忆尺**：独立轻量表 `product_price_memory` 按归一化品牌、品类、系列与规格提示记住同款最近一次价格与历史最低价，**不写入严格单价账本 `price_history`，也不影响月报**。同一商品本次明确价格比上次见过价低 ≥5%（如 ¥9.80 → ¥8.80）时，即使本地严格账本不足 3 天，或缺克重未入单价账本，也会推送 `🟢 降价提醒` 并展示 `📌 同款上次见过 ¥9.80（X小时/天前）→ 本次 ¥8.80（少花 ¥1.00）`；缺克重会附注 `缺克重请确认同包装`。同价或跌幅 <5% 不会因此重复打扰，也不会虚标「破底新低」。
- **值得买原帖步骤回补算价**：当值得买条目初判规格不全、未入账，但已抓取公开原帖且在 `▸ 怎么买` 步骤里找到新规格或实付信息（例如「450g×1到手9.8元」）时，会把步骤交给 DeepSeek 补算一次（受每日调用额度约束），再重跑确定性算价与入账，避免出现「上面写规格不足未入账、下面写 450g×1 到手 9.8 元」的矛盾；补算失败或额度耗尽时保留初判并附上步骤。

```text
线报酷设备托管 → 可选 pusher → 内网 Webhook → 核心服务 → SQLite 本地记录
                                             ├→ DeepSeek 按需解析
                                             ├→ 公开行情、热榜与社区状态
                                             ├→ Telegram 私聊、按钮和月报
                                             └→ 企业微信自建应用（可选，默认关闭）
```

| 你想先做什么 | 需要准备 | 如何知道成功 |
|---|---|---|
| 跑通本机 | 项目源码、Docker、Compose V2、Python 3、curl | `/healthz` 正常，模拟入站收到事件编号 |
| 用手机查状态和热榜 | 专用 Telegram Bot、自己的私聊 ID | `ping` 返回北京时间，`状态` 返回运行信息 |
| 试算价格与记账 | 可用的 DeepSeek Key 和少量额度 | 模拟或手动记账被解析，可查看用量 |
| 自动收线报 | 线报酷设备托管权限、自定义 Webhook、个人托管配置 | 新事件到达，符合规则时推送 |

> 当前版本聚焦家庭快消品（早餐面点、米面粮油、调味、生鲜冻肉与半成品、乳品、纸品、仅进口款洗护牙膏）。只改 YAML 无法让模型和算价器支持全新品类；商品图文与第三方托管脚本的权利说明见文末。

---

## 1　只启动核心，先不填第三方账号

从仓库解压或克隆到**独立的新目录**，进入含 `docker-compose.yml` 的根目录。第一次启动需要能下载依赖与基础镜像。以下命令在运行 Docker 的宿主机执行，不要在容器终端或其他项目目录执行。

```sh
docker version
docker compose version
python3 --version
ls -a
```

确认目录中有 `.env.example`、`config/rules.example.yaml`、`app/`、`Dockerfile`。下面的初始化脚本仅适用于新安装，遇到已有 `.env` 会拒绝覆盖。它会生成随机 Webhook 密钥并保存在本机，保留干跑与每日 10 次模型额度，关闭图片、自动月报与实时推送。

```sh
python3 - <<'PY'
from pathlib import Path
import os, secrets
src = Path(".env.example").read_text(encoding="utf-8-sig")
values = {
    "WEBHOOK_TOKEN": secrets.token_urlsafe(32),
    "DRY_RUN": "true", "DAILY_LLM_CAP": "10",
    "ENABLE_PHOTO_CARDS": "false", "ENABLE_MONTHLY_REPORT": "false",
    "DEEPSEEK_MODEL": "deepseek-flash",
    "DEEPSEEK_API_KEY": "", "TG_BOT_TOKEN": "", "TG_ALLOWED_CHAT_ID": "",
    "TG_PROXY": "", "XB_CLIENTS": "",
}
lines = [s for s in src.splitlines() if s.partition("=")[0].strip() not in values]
lines.extend(f"{k}={v}" for k, v in values.items())
os.umask(0o077)
with Path(".env").open("x", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
print("初始化完成。请勿分享 .env。")
PY
```

两个镜像均以 `1000:1000` 运行。先建好核心数据、托管状态与日志目录再启动；`docker compose` 自动创建缺失的绑定目录时通常属主为 root，容器用户可能无法写入 SQLite。若 `id -u` 不是 1000，在普通 Linux 上仅对这三个新建空目录授权；NAS 使用共享文件夹 ACL 或用户映射时，在管理面板授予对应容器用户读写权限。不要对已有数据目录递归改权，也不要设为全员可写。

```sh
mkdir -p data/core data/xianbao logs
id -u
ls -ldn data data/core data/xianbao logs config
```

仅在新建的原生 Linux 目录属主不匹配且已确认路径时执行 `sudo chown 1000:1000 data/core data/xianbao logs`。确保容器能读取 `config/` 与规则文件；宿主机 `config/` 会遮住镜像内同路径文件，请保留示例规则。[Docker 挂载说明](https://docs.docker.com/engine/storage/bind-mounts/)

```sh
docker compose config -q
docker compose up -d --build deal-monitor
docker compose ps
curl -fsS http://127.0.0.1:18080/healthz
```

首次构建后等服务就绪。预期 `status` 为 `ok`，`db.ok` 和 `dry_run` 为真，`webhook_token_configured` 为真，`telegram.configured` 与 `llm.configured` 为假；托管容器不启动是正常的。[Compose 可选服务](https://docs.docker.com/compose/how-tos/profiles/)

**发一条合成线报。** 在模型和 Telegram 均留空时运行下面的命令。它从核心容器内部调用自身，不显示密钥，会写入一条本地入站记录。

```sh
docker compose exec -T deal-monitor python - <<'PY'
import json, os, urllib.request
data = {"title":"验收样例 大米 5kg","summary":"模拟一件","price_raw":"29.90"}
req = urllib.request.Request(
    "http://127.0.0.1:8000/webhook/xianbao",
    data=json.dumps(data).encode(),
    headers={"Content-Type":"application/json","X-Webhook-Token":os.environ["WEBHOOK_TOKEN"]},
)
with urllib.request.urlopen(req, timeout=5) as r:
    result = json.load(r)
print({k: result.get(k) for k in ("ok","event_id","deduped")})
PY
```

首次应有 `ok=true`、`event_id` 和 `deduped=false`。短时间重复发同一条可能被去重。只做这一步不会生成实买记录。**宿主机用 18080，容器内用 8000。** 无需开放公网端口或为服务配置域名。

---

## 2　让自己的 Telegram 私聊能用

1. 用 Telegram 官方 [@BotFather](https://t.me/BotFather) 的 `/newbot` 创建专用机器人，只把 Token 保存在自己设备上。私聊该机器人，发送 `/start`。[官方创建说明](https://core.telegram.org/bots/tutorial)
2. 如果已知道自己的数字私聊 ID，可直接到下一步。否则在能直连 Telegram 的可信本机终端运行下段脚本，用不回显的输入框粘贴新 Bot 的 Token。**只对尚未启动轮询、未设置 Telegram Webhook 的个人新 Bot 使用**，并确保只有自己给它发过私聊。脚本只输出匹配的私聊 ID，不显示消息正文。无法直连时换到能访问 Telegram 的可信电脑完成。[接收更新说明](https://core.telegram.org/bots/api#getupdates)

```sh
python3 -c '
import getpass, json, urllib.request
token = getpass.getpass("Bot Token（不回显） ").strip()
try:
    with urllib.request.urlopen("https://api.telegram.org/bot"+token+"/getUpdates?timeout=0", timeout=10) as r:
        updates = json.load(r).get("result", [])
    chats = [x.get("message", {}).get("chat", {}) for x in updates]
    ids = {x["id"] for x in chats if x.get("type") == "private" and "id" in x}
    print(next(iter(ids)) if len(ids) == 1 else "未找到唯一私聊，请检查专用 Bot 和 /start。")
except Exception:
    print("查询失败，请核对网络、Token 及是否已有轮询或 Webhook。")
'
```

3. 用本地编辑器修改 `.env` 已有行：`TG_BOT_TOKEN` 填 Bot Token，`TG_ALLOWED_CHAT_ID` 填自己的数字私聊 ID（不是用户名或群号）。能直连或透明代理已覆盖容器时 `TG_PROXY` 留空；否则填容器可达的可信代理 URL，形如 `http://代理主机:端口` 或 `socks5://代理主机:端口`。容器内 `127.0.0.1` 代表容器自身。不要把代理账号和地址发进群聊。
4. 重新创建核心容器加载环境变量，再在私聊发送 `ping`、`状态`、`帮助`。只有 Telegram 客户端使用项目的 `TG_PROXY` 设置；模型与公开数据接口分别直连，需要分别验证连通性。

```sh
docker compose up -d --force-recreate deal-monitor
```

---

## 3　小额度验证模型

- 在 [DeepSeek 官方文档](https://api-docs.deepseek.com/zh-cn/) 确认当前账号可用模型与计费。编辑 `.env` 的 `DEEPSEEK_API_KEY`，保持直连地址 `https://api.deepseek.com`。模板与初始化脚本使用当前推荐模型 `deepseek-flash`；如官方文档调整模型名称或计费，请以官方文档为准并相应修改 `DEEPSEEK_MODEL`。
- 保留 `DRY_RUN=true`、`DAILY_LLM_CAP=10`。重新创建核心容器，发送 `状态` 检查配置。需要试解析时，发送 `记账 五常大米 5kg 39.90元`，用 `已买` 核对，最后在确认面板撤销这条测试记录；已撤销的记录再点同一张卡的「我买了」会进入恢复确认，不会重复入账。
- **干跑仍会写数据库，填入模型密钥后可能收费。** 每日上限按请求次数计算，重试、手动记账以及「原帖步骤回补算价」都会占用次数。只想看本地入站时保持 Key 为空。测试记录不要带入正式账本。
- 模型会接收标题、摘要、分类、原始价格、历史低价标记与来源等字段，手动记账内容也会送去解析。不要输入地址、手机号、订单号、支付凭据或完整购物小票。

---

## 4　按需接入线报酷

先确认账号具有设备托管和自定义 Webhook 功能。具体入口、权益、频率及模板变量以自己的后台为准。[线报酷开放接口](https://new.xianbao.fun/docs/api)

**配置渠道。** 在设备托管下新建自定义 Webhook：方法选 `POST`，目标填 `http://deal-monitor:8000/webhook/xianbao`，请求头 `Content-Type` 填 `application/json`，`X-Webhook-Token` 的值与本机 `.env` 内随机生成的 `WEBHOOK_TOKEN` 一致。密钥只交给受信任的渠道配置端，不放在 URL 中。这个服务名只在同一 Compose 网络内生效，云端测试可能无法解析它。`WEBHOOK_TOKEN` 为空或仍是占位值时，核心会直接返回 HTTP 503。

请求体示例可按后台实际变量调整。使用平台提供的 JSON 变量转义方式，避免标题中的引号或换行破坏请求体。

```json
{
  "title": "{标题}",
  "content": "{纯文字含链接}",
  "summary": "{内容摘要}",
  "category_raw": "{分类名}",
  "price_raw": "{价格}",
  "history_low": "{历史低价}",
  "url": "{链接}",
  "date": "{日期}",
  "time": "{时间}"
}
```

如后台不提供某变量，去掉对应字段，别把花括号原文当作实际值。先选一个渠道、一条简单关键词规则，例如「大米」。规则要绑定刚建的自定义渠道并启用。多关键词按界面示例分隔，若界面要求 `#` 就用 `大米#花生油`。可选的「成功返回含」先留空，避免空格差异导致误判。

**配置托管账号。** 在设备托管中取得自己生成的 UID 和推送密钥。只在本地编辑 `.env` 已有的 `XB_CLIENTS` 行；下面是虚构结构，数字和密钥均须替换。最外层单引号属于 Compose 文件语法，内部为合法 JSON 双引号。[Compose 引号规则](https://docs.docker.com/compose/how-tos/environment-variables/variable-interpolation/)

```dotenv
XB_CLIENTS='[{"uid":123,"key":"替换为本人推送密钥","name":"个人"}]'
```

核心服务只接收 `docker-compose.yml` 中显式列出的环境变量，**不会读取 `XB_CLIENTS`**；只有 `xianbao-pusher` 容器读取它。核心数据在 `./data/core`，托管状态在 `./data/xianbao`，互不覆盖。不要把完整 `docker compose config`、容器环境、管理界面或完整日志贴到外部。

```sh
docker compose --profile pusher config -q
docker compose --profile pusher up -d --build
docker compose --profile pusher ps
```

确认核心健康、托管服务在运行，观察下一条符合规则的新事件。用 `最近 3` 和 `状态` 看入站与过滤。确认正确后才把 `DRY_RUN` 改成 `false`，再执行 `docker compose --profile pusher up -d`。需停托管时执行 `docker compose --profile pusher stop xianbao-pusher`，核心仍可用于查价与记账。

---

## 5　每天怎么用

| 分组 | 私聊输入 | 菜单命令 | 作用 |
|---|---|---|---|
| 逛好价 | 帮助 / 菜单 | `/help` | 查看说明，`/start` 也可用 |
| 逛好价 | 热榜 今日 | `/hot` | 默认一小时榜，可选今日、3 小时 |
| 逛好价 | 搜 咖啡豆 | `/search` | 搜索公开线报（前 10 条） |
| 逛好价 | 关注 咖啡豆 50 | `/watch` | 新增/更新随手关注（可选上限价，元） |
| 逛好价 | 关注列表 | `/watches` | 查看关注词、上限价与累计提醒次数 |
| 逛好价 | 取消关注 咖啡豆 | `/unwatch` | 按关键词或列表编号移除关注 |
| 逛好价 | 红包 / 外卖券 | `/coupon` | 查看可用活动入口 |
| 逛好价 | 最近 3 | `/recent` | 最近入站，默认 5 条、最多 10 条 |
| 逛好价 | 今天 | `/today` | 查看当日有效好价 |
| 逛好价 | 查价 五常大米 | `/price` | 本地行情、个人实买与外部参考 |
| 账本 | 记账 五常大米 5kg 39.90元 | `/buy` | 解析并写入个人记录，需模型 |
| 账本 | 已买 大米 | `/bought` | 查看实买历史 |
| 账本 | 月报 2026-11 | `/report` | 不填月份查当月 |
| 偏好 | 缺货 油-压榨花生油 | `/low` | 放宽该品类提醒 |
| 偏好 | 静音 纸品 30 | `/mute` | 常规提醒静音 30 天，破底仍可提醒 |
| 偏好 | 恢复 纸品 | `/normal` | 恢复档位，也支持恢复同款 |
| 偏好 | 拉黑 示例词 | `/block` | 动态屏蔽 |
| 偏好 | 黑名单 | `/blocks` | 查看已屏蔽词 |
| 偏好 | 解封 示例词 | `/unblock` | 移除屏蔽 |
| 系统 | 状态 | `/status` | 查看入站、解析、用量与运行状态 |
| 系统 | ping | `/ping` | 检查连通性和北京时间 |

**卡片按钮。** 卡片固定为清爽 2 排：上排有可识别购买地址时显示「直达购买 ↗ / 看原文 ↗」，否则保留来源入口；下排是「🛒 我买了 / 🚫 买不到 / ❌ 算错了」。「买不到」用于反馈可买性，「算错了」用于纠正关联行情。

- **修改金额/数量**：实际金额不同点「改实付价」，规格数量不同点「改数量」，在 5 分钟内**直接回复最新提示**。一次只修改一笔；只有不引用消息直接发送纯数字时才会匹配最新有效会话。若明确引用了旧提示或已过期的提示，会收到「该修改提示已过期，未改动任何记录」，不会误改其他订单；完成后用「已买」核对。
- **撤销与恢复**：撤销后记录会从有效账本移除；再点同一张卡片的「我买了」会先展示原实付、数量、购买日期，并出现 `[✅ 确认恢复这笔]` 与 `[取消]`。确认后原子恢复同一笔并递增版本号，最多保留一笔有效记录；旧版撤销按钮会因版本校验失效，不会误伤恢复后的记录。测试或误记时，按此流程核对后再清理。
- **防误改与防重**：修改提示发送失败不会创建无归属会话；重复点击「我买了」不会重复生成有效购买记录。
- **同款降价提醒**：卡片可能出现 `🟢 降价提醒`，并在正文显示 `📌 同款上次见过 ¥9.80（X小时/天前）→ 本次 ¥8.80（少花 ¥1.00）`；若本次缺少克重/规格，还会提示 `缺克重请确认同包装`，此时不显示「破底漏价」或「创近90天新低」。这条同款记忆独立于严格单价账本：缺克重报价只记入 `product_price_memory`，不会写进 `price_history`，也不会改变月报口径；完整有效报价仍按原规则正常入账。
- **原帖步骤回补算价**：公开原帖已抓取到「怎么买」步骤且包含规格/实付（如 `450g×1到手9.8元`）时，核心会补算一次并重新走确定性算价与入账；补算会占用当日模型额度。未补算成功时仍显示原提示并保留已抓取的步骤。

---

## 6　偏好、地区、图片与月报

- **关键词和品牌**：需要自定义时，先复制 `config/rules.example.yaml` 为 `config/rules.yaml`，已有文件勿覆盖。修改 `whitelist`、`hard_blacklist`、`gate_blocklist`、`paper_allowed_brands` 等相应列表并保持 YAML 缩进。品类提示不等于放行规则。修改后运行 `docker compose restart deal-monitor`，查看本机启动日志确认实际加载文件。缺少 `config/rules.yaml` 时会自动回退示例规则；如果自定义 `rules.yaml` 存在但解析失败，启动日志、`/healthz` 的 `rules_warning` 与 Telegram `状态` 面板会显示「规则告警：已回退示例规则」，不要把回退后的示例配置误当成自定义配置已生效。
- **补货周期**：可在 `repurchase_days` 下调整 `oil`、`rice`、`paper`、`frozen`、`imported` 的正整数天数。自动月报由 `ENABLE_MONTHLY_REPORT` 控制，开启后每月 1 日北京时间 10 点起发送上月报告，空月跳过。
- **冷启动参考线**：`config/rules.example.yaml` 的 `cold_start_baselines` 按受控细分品类给出米面粮油/调味/面点烘焙/纸品/进口洗护牙膏的保守常识阈值（单位与算价器标准单位一致；进口洗衣液按 `元/L` 配置，`元/斤` 自动折半匹配）。仅在精确同款与同品类头部参考均不足 3 个有效日时参与第三层兜底，本地满 3 天自动退场；只用于 `🟢 常规好价` 提醒，不宣称新低/破底，也不把参考线数值写入行情账本。可按自己的地区和消费习惯调整或删除该配置段，修改后重启核心生效。
- **地区**：默认留空 `USER_REGION_PROVINCE` / `USER_REGION_CITY`，此时仅展示原文提取到的限区提示（纯「全国/不限」不提示）。填写你所在省/市后，规则会对「某省/某市除外」等排除语句给出提醒，并且明确排除优先于「全国」；本地正向提及不告警。`REGION_HARD_FILTER=true` 时，明确排除已配置省/市的报价不推送（仍正常入账）；默认 `false` 仅提示。修改 `.env` 后运行 `docker compose up -d --force-recreate deal-monitor` 生效。
- **月报口径**：月报按北京时间自然月统计有效实买现金支出，预计返卡/返利单独展示，不混入现金支出。节省估算使用**购买时点冻结的参考基准**：取购买前 90 天 `[购买时间-90天, 购买时间)`（排除触发该笔购买的报价），仅匹配同品牌、同品类、同系列、同标准单位，按北京时间每日最低有效单价取中位数，要求至少 3 个有效日；不满足则显示样本不足、不计入可比交易，且不会跨品牌放宽。基准、样本日数与算法版本随交易保存，之后改实付价或市场新增报价都不会改写历史结论（150 天后重查结果仍稳定）。月报始终分列「低于参考价合计」与「高于参考价合计（如有）」，不把高于参考价的部分净额虚报成节省。同款产品价格记忆尺是独立表，不参与月报统计，也不会把缺克重报价塞进严格单价历史。
- **同款价格记忆与补算口径**：记忆表按归一化 `brand + category + series_or_product + spec_hint` 聚合，规格提示会把重量归一到克、容量归一到毫升并带上包装数量；缺克重归入独立的未知规格桶并标注提醒。每次通过门禁且有明确标价/实付价的报价都会更新最近价与历史最低价（无论之前是否推送）；只有本次明确价格低于上次见过价 ≥5% 才触发降价提醒并允许突破 12 小时冷却。原帖步骤补算仅在初判规格不全、且已抓取步骤包含规格/价格线索时尝试一次，结果仍需通过确定性算价、证据和置信门禁才入账。
- **商品图片**：默认 `ENABLE_PHOTO_CARDS=false`，不抓取外部图文，使用文字卡片。确认内容与授权允许后再设为 `true`；开启后会先解析公开页面并保留「怎么买」步骤与静态直达链接，再在统一剩余时间预算内按「价格明细图 → 商品主图」下载校验，超时或失败仍保留步骤/链接并降级文字。旧参数 `CARD_ACTION_LAYOUT` 不再改变两排布局。
- **纯净好价群广播**：默认关闭。「`/chatid` 查群 ID」与「填入 `TG_BROADCAST_CHAT_IDS` 启用广播」是两步，未启用广播时也可以先用 `/chatid` 查询：
  1. 先把 Bot 拉进目标群/频道并确保其能发言；
  2. 仅用于查询群 ID：由 `TG_ALLOWED_CHAT_ID` 对应本人在群内发送 `/chatid`（或 `/chatid@本机器人用户名`）。Bot 不会在群里回复，而是私聊一条回执，包含群标题、数字 `chat_id`（如 `-1001234567890`）和 `.env` 填写提示。这一步不会启用任何群广播；
  3. 确认要把哪些群的商品卡同步到群后，再在本机 `.env` 添加或修改 `TG_BROADCAST_CHAT_IDS=`，多个群用英文逗号分隔（如 `-1001234567890,-1009876543210`）；
  4. 先运行 `docker compose config -q` 检查 Compose 语法；需要核对广播目标数量时只打印计数（如 `docker compose config | grep -c 'TG_BROADCAST_CHAT_IDS'`），不要把完整配置贴到外部（可能包含密钥）。再运行 `docker compose up -d --force-recreate deal-monitor` 生效。
  群广播只用独立队列项发送脱敏商品卡：不显示个人实买对比 / 个人史低，按钮仅第 1 排链接按钮，群内只读；可按需设置 `BROADCAST_PREFER_PRODUCT_PHOTO=true` 让群只尝试复用公开商品主图（默认 `false` 沿用主卡首图复用）。已移除的群会在启动/发送前取消旧待发任务；被踢、找不到群或群迁移会终止旧目标重试（迁移只私聊提示本人，不自动转发），不影响你的私聊送达、12h 冷却和账本记录。未配置该变量时完全不启用。
- **随手关注盯货**：私聊发送 `关注 <关键词> [上限价]`（如 `关注 咖啡豆 50`、`关注 牛奶 35元`；也可用 `/watch`）即可新增关注；同关键词再次发送会更新上限价，最多 20 个词。首次建词会静默记录当前搜索结果，不推旧帖，并回复最新 1 条参考。后台默认每 300 秒检查（`WATCH_POLL_INTERVAL_SECONDS`，最小 60 秒，无关注词时零请求），同时 Webhook 入站里未进入常规目标主流程但有明确标题/关键词命中的条目会走关注直通车；若该条目已作为常规商品卡推送，则只记已见、不重复双发。设了上限价但条目提取不到明确价格时不会乱推；黑名单/动态屏蔽/明确失效共识同样过滤。发送 `关注列表`（`/watches`）查看上限价与累计提醒次数，发送 `取消关注 关键词` 或 `取消关注 列表编号`（`/unwatch`）移除。关注提醒不会写入行情账本、个人实买或月报。默认只发本人私聊（带 `[🔕 取消关注]` 按钮，仅本人可点）；只有显式设置 `WATCH_BROADCAST_ENABLED=true` 且配置 `TG_BROADCAST_CHAT_IDS` 时，关注提醒才会同步一条独立公开群正文（不含关注词、上限价或取消关注按钮，仅第 1 排只读链接按钮），其他群成员仍无法通过群操作机器人。
- **会员与权益**：模板保留面向家庭快消的进口洗护/牙膏、返卡/京豆等既有口径，YAML 不提供地区、会员、返利总开关；先读原文与结算页确认适用性，不要盲信卡片估算。

---

## 7　常见故障

| 现象 | 先检查 |
|---|---|
| 核心反复重启或 SQLite 只读 | `data/core/`、`logs/` 的属主、ACL、磁盘空间与容器用户映射；SQLite 还需在同目录写 WAL 文件。 |
| 规则加载失败或偏好没生效 | 宿主机 `config/` 是否保留示例文件，YAML 是否有制表符或缩进错误；查看 `/healthz.rules_warning`、启动日志和 Telegram `状态` 是否提示已回退示例规则。 |
| 18080 被占用 | 只改映射左侧宿主端口，保留 `127.0.0.1` 和容器 8000。不要在生产目录内再启动一份相同容器名的实例。 |
| Docker 拉镜像或找不到配置 | 检查当前账号能否运行 `docker version`、访问镜像源并读取自己的 Docker 配置；`DOCKER_CONFIG` 无需照搬他人设置。 |
| 机器人没有回复 | 核对自己的私聊 ID、`/start`、代理地址和 Bot 是否被另一服务轮询。Telegram Webhook 与本项目的线报酷入站 Webhook 是两件事。 |
| Webhook 401 / 503 | 401 先核对请求头密钥；503 表示核心未配置有效 `WEBHOOK_TOKEN`（为空或仍是占位值）。手工修改 `.env` 后重新创建容器。 |
| 有入站、没商品卡 | `DRY_RUN`、模型密钥与额度、门禁、静音、去重和判价都会影响推送。入站成功不保证触发通知。 |
| 托管配置报错或构建失败 | 先检查 JSON 外单内双引号、账号权限、目录可写性。官方脚本校验值变化时暂停托管并复核版本，勿跳过校验。 |
| 公开接口返回 429 | 按 `Retry-After` 等待，暂停重复查询，不用多个实例同时刷取；行情与公开接口客户端已内置限流/冷却。 |
| 修改规则或模型后疑似没生效 | 区分 `restart`（只重读规则/重启进程）与 `up -d --force-recreate`（重新加载 `.env`）；解析缓存键包含完整模型输入、模型名、提示词与算力版本，输入变化会自动重算。换一条新样本验证。 |
| 群广播没收到 / 群里发 `/chatid` 没反应 | 确认 `TG_BROADCAST_CHAT_IDS` 已写入 `.env` 并重新创建过核心容器；`/chatid` 只接受 `TG_ALLOWED_CHAT_ID` 本人在 `group/supergroup` 发送，回执发在私聊而不是群里；检查 Bot 是否仍在群内且有发言权限；群内其他人的命令与按钮回调按设计静默忽略。 |

---

## 8　备份、恢复与使用边界

升级或大改规则前，用 SQLite 备份接口做一致性副本，另行安全保管 `.env`、私有规则与托管状态。下面仅备份本地账本数据库，需核心运行正常且磁盘空间充足；它会在 `data/core/` 生成新文件，验证后应转移到受保护的独立位置。

```sh
docker compose exec -T deal-monitor python - <<'PY'
import os, sqlite3, time
from pathlib import Path
from contextlib import closing
src = Path(os.environ.get("DB_PATH") or "/app/data/deal_monitor.db")
target = src.with_name("backup-" + str(time.time_ns()) + ".sqlite3")
with closing(sqlite3.connect(src.as_uri()+"?mode=ro", uri=True)) as a, closing(sqlite3.connect(target)) as b:
    a.backup(b)
    if b.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        raise SystemExit("备份校验失败，请检查存储情况。")
print("备份已校验", target.name)
PY
```

恢复必须按「一致性备份 → 独立目录校验 → 停写整目录切换并保留旧 WAL/SHM 回退目录 → 失败即停」执行，任一步失败都不要继续下一步。

1. **一致性备份**：使用上面的备份脚本生成 `data/core/backup-<时间>.sqlite3`，记下文件名。
2. **在独立临时目录校验副本**（不要直接在 `data/core` 里试开，也不要覆盖现有库）：

```sh
set -euo pipefail
BACKUP="data/core/backup-替换为实际文件名.sqlite3"
TMP="$(mktemp -d)"
cp "$BACKUP" "$TMP/deal_monitor.db"
python3 - "$TMP/deal_monitor.db" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
try:
    assert conn.execute("PRAGMA quick_check").fetchone()[0] == "ok", "quick_check failed"
    tables = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    )]
    print("校验通过：业务表数量", len(tables))
    print("事件记录数", conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0])
finally:
    conn.close()
PY
rm -rf "$TMP"
```

3. **停写后整目录切换，保留旧目录（含旧 `-wal`/`-shm`）作为回退**：

```sh
set -euo pipefail
cd /替换为项目根目录
docker compose stop deal-monitor
BACKUP="$PWD/data/core/backup-替换为实际文件名.sqlite3"
STAMP="$(date +%Y%m%d-%H%M%S)"
mv data/core "data/core.rollback-$STAMP"   # 旧库+WAL/SHM 原样保留，绝不混用
mkdir -p data/core
cp "$BACKUP" data/core/deal_monitor.db
chmod 644 data/core/deal_monitor.db
docker compose up -d --no-deps deal-monitor
```

4. **健康校验；失败即停并回退**：

```sh
curl -fsS http://127.0.0.1:18080/healthz
```

健康检查失败时不要继续清理回退目录；先停核心、把旧目录换回来再启动：

```sh
docker compose stop deal-monitor
rm -rf data/core
mv "data/core.rollback-替换为上面的时间戳" data/core
docker compose up -d --no-deps deal-monitor
```

确认新库数据正确并稳定运行前，始终保留 `data/core.rollback-*` 目录；确认无误后再自行选择持久位置归档并清理。

不要把账本、令牌、截图、备份或个人日志上传到仓库。若从较旧版本升级，本版本核心数据目录为 `./data/core`；停核心并完成备份后，将旧 `data/deal_monitor.db`（连同 `-wal`/`-shm`）成套保留或原样移入 `data/core/`，再启动新 Compose。

### 环境变量与测试速查

- 常用变量：`TZ`、`DRY_RUN`、`WEBHOOK_TOKEN`、`TG_BOT_TOKEN`、`TG_ALLOWED_CHAT_ID`、`TG_PROXY`、`TG_BROADCAST_CHAT_IDS`、`BROADCAST_PREFER_PRODUCT_PHOTO`、`WATCH_BROADCAST_ENABLED`、`DAIRY_IMPORT_ONLY`、`WECOM_CORP_ID`、`WECOM_AGENT_ID`、`WECOM_SECRET`、`WECOM_TO_USERS`、`WECOM_PROXY_URL`、`WATCH_POLL_INTERVAL_SECONDS`、`DEEPSEEK_API_KEY`、`DEEPSEEK_BASE_URL`、`DEEPSEEK_MODEL`、`DAILY_LLM_CAP`、`ENABLE_PHOTO_CARDS`、`ENABLE_MONTHLY_REPORT`、`USER_REGION_PROVINCE`、`USER_REGION_CITY`、`REGION_HARD_FILTER`。托管服务另有 `XB_HOST`、`XB_INTERVAL`、`XB_CLIENTS`（仅 pusher 读取）。
- 本地测试（Python 3.11，先 `pip install -r requirements.txt`）：

```sh
python -m unittest discover -s tests
```

- 当前版本 `1.1.23`；`/healthz` 返回 `status/version/db/telegram/wecom/llm/webhook_token_configured/rules_warning/rules_info`（含 `brand_deal_cooldown_minutes`、`wecom_cover_mode` 等）与顶层 `wecom_cover`（v1.1.17 起）/`require_spec_unit_in_gate`/`below_lower_bound`/`radar` 等字段，可用于核对部署状态。零依赖以外的外部服务需要自行申请并遵守其条款。升级已有数据库时只需正常启动，核心会自动无损创建 `product_price_memory` / `price_memory_observations` / `custom_watches` / `watch_seen` 表并追加所需列（如 `risk_flags_json`、`comparison_source`、`cold_baseline_unit`、`cohort_days`、`cohort_median_unit`、`size_missing_warning`、`memory_compare_json`、关注 `watch_id/watch_version/source/source_article_id` 与 `watch_seen.last_seen_at/last_price_cents/notified_at`、通知版本/父任务/错误原因列等），并为 `price_history(event_id)` 建部分唯一索引、为 `price_memory_observations(event_id)` 建防重索引，不清空既有账本/行情/实买记录；群广播与企业微信子任务复用 `notify_queue`（v1.1.9/v1.1.10/v1.1.11/v1.1.12 不新增/不修改任何表列或索引，仅复用渠道子任务）。当前全量测试 582 项（v1.1.23 新增 `tests/test_phase54.py` 16 项 + v1.1.22 新增 `tests/test_phase53.py` 9 项 + v1.1.21 新增 `tests/test_phase52.py` 17 项 + v1.1.17 新增 `tests/test_phase48.py` 39 项企微海报封面/多图选图/缓存配额/上传协议/配置预算回归；v1.1.16 新增 `tests/test_phase47.py` 14 项；v1.1.15 更新 `tests/test_phase42.py` 并新增 2 项 WebP/京东阿里直链图床主流程集成回归，`tests/test_phase46.py` 共 23 项；v1.1.14 新增 `tests/test_phase46.py` 原始 21 项、v1.1.13 新增 `tests/test_phase45.py` 17 项、v1.1.12 新增 `tests/test_phase44.py` 26 项、v1.1.11 新增 `tests/test_phase43.py` 19 项、v1.1.10 新增 5 项多行企微卡片回归、v1.1.9 `tests/test_phase42.py` 26 项、v1.1.8 新增 `tests/test_phase41.py` 17 项、v1.1.7 `tests/test_phase40.py` 18 项与 `test_phase38.py` 1 项、v1.1.6 `tests/test_phase39.py` 10 项、v1.1.5 `tests/test_phase38.py` 12 项与 v1.1.4 `tests/test_phase37.py` 15 项），可在源码根目录运行 `python -m unittest discover -s tests` 复核。


### 企业微信自建应用通知（v1.1.9/v1.1.10，可选，默认关闭）

- **独立自建应用**：本功能通过独立企业微信自建应用做纯出站通知（仅 `GET /cgi-bin/gettoken` 与 `POST /cgi-bin/message/send`），不需要客户群、不新增公网回调、不邀请成员、不扩大旧应用可见范围、不复用其他应用 Secret；原 TG 私聊/群功能保持不变。
- **启用前提（由账号管理员确认）**：独立好价自建应用已创建，成员在应用可见范围内，应用已配置到微信插件且成员开启插件接收，服务器出口 IP 已加入应用可信 IP（如返回 `60020` 请核对可信出口 IP）。若原有 MP 应用、入库通知等应用设置为全员可见，请先确认成员范围与通知权限已隔离，避免重复推送或向其他成员泄露。首次启用建议 `WECOM_TO_USERS` 只填本人 UserID。
- **五项可选配置（全部留空=默认关闭，不影响现有 `.env`）**：`WECOM_CORP_ID`（必填非占位符）、`WECOM_AGENT_ID`（正整数）、`WECOM_SECRET`（必填非占位符，不输出/不入队/不入日志）、`WECOM_TO_USERS`（英文逗号分隔严格 UserID，大小写不敏感去重保序，最多 1000 人，任一项非法整体禁用）、`WECOM_PROXY_URL`（留空用官方 `https://qyapi.weixin.qq.com`；自定义仅允许管理员确认可信的 HTTPS 反代并保留路径前缀，拒绝 HTTP/非法端口/缺主机/userinfo/查询/片段/空白控制字符，非法值禁用且不回退）。配置按核心进程启动时加载，**白名单或配置变更需重建核心容器生效，不能依赖改文件即时撤销**。使用反代时请在代理访问日志策略中关闭或脱敏 `/cgi-bin/gettoken`、`/cgi-bin/message/send` 的查询串与请求体，禁止将真实凭据交给公共转发服务。
- **开关与行为**：`DRY_RUN=true` 时不取令牌、不发送、不新增企微待发任务，并清理旧企微任务（恢复实时模式不补发）。半配置、无有效白名单、关闭通道均阻止发送；临时网络错误按重试处理。缺少有效 TG 私聊配置时不产生新企微任务，也不会伪造 TG 主任务；TG sender 暂不可用但有效配置仍在时，已有且通过复核的企微任务仍可独立处理。`WATCH_BROADCAST_ENABLED` 为 false 时 `wecom:watch_alert` 不发；开启后该开关同时作用于 TG 群公开正文与企业微信关注公开卡。
- **卡片与“接口受理”≠“手机实收”**：仅商品卡 `hot/normal/price_drop/spec_warning` 与公开关注卡进入企微，文案与图片从公开字段重建纯文本（无 TG HTML/键盘、无个人实买对比/个人史低、无关注前缀/上限价/取消按钮/回调）。标题/摘要上限 128/512 UTF-8 字节，链接与图片 URL 上限 2048 字节；仅公开 HTTPS 链接。仅开图且原图/最终图均为可信 JPG/PNG/WebP、宽高均 ≥200 且比例在 `[0.75, 2.4]`、URL 匹配快照 `main_image_url` 且通过最终直链验收时发 `news`（每条仅一篇 `articles`）：可信 SMZDM 直链主图沿用兼容；Webhook 备选图仅允许 `l.guangdiu.com`、`zdmimg.com`/真实子域与 v1.1.15 新增的 `360buyimg.com`/`alicdn.com` 及真实子域直链，或限定 `img01`–`img04.sogoucdn.com` 代理解包到 zdmimg 的 JPG/JPEG/PNG/WebP 最终直链，代理响应本身的尺寸/类型不作为封面凭据，最终直链独立受限核验；未知图源/GIF/SVG/ICO/TXT 等不支持扩展/订单截图/`detail_image_url`/明细图冲突/无图/关图/低于下限/校验失败均发 `textcard`（按钮“查看详情”），不额外抓图，不因图片失败丢失文字任务。不承诺所有微信客户端一定显示 WebP。接口 `errcode=0` 只代表**企业微信接口已受理**，不代表微信端已读、图片已加载或全员送达；重试受 `enable_duplicate_check=1`、`duplicate_check_interval=7200` 保护但不能保证严格只发一次；接口已受理后即使手机未显示封面也不会补发。
- **模拟预览（以下均为合成模拟数据，未真实发送）**：
  - `textcard`（无可用主图或关图时）：标题 `🟢 常规好价｜示例牌 东北大米`；摘要（5 行纯文本，`\n` 分隔）：
    ```text
    示例商城 · 5kg，共 10 斤
    券后实付 ¥39.90，返 ¥5.00 → 折合 ¥34.90（约 ¥3.49/斤）
    ▸ 同类参考：同品类近90天均价 ¥4.29/斤
    ⚠️ 限区：示例地区除外
    ▸ 怎么买：领券后下单 1 件
    ```
    链接 `https://www.smzdm.com/p/900000001/`；按钮 `查看详情`。
  - `news`（可信公开商品主图）：标题/摘要/链接同上；封面图 `https://img.example.com/mock-main.jpg`（`image/jpeg`，仅一篇 `articles`）。
- **回退与停发**：先停止新版本核心并等待在途工作结束；在停写状态下用新版本停发工具只取消/隔离未完成的 `wecom:%` 任务并确认 `pending + sending = 0` 后再启动上一版（当前为 v1.1.19；不得直接切旧镜像造成跨渠道投递，也不得用旧库覆盖上线后新增实买）：
  ```sh
  docker compose stop deal-monitor
  docker compose run --rm --no-deps --entrypoint python3 deal-monitor:1.1.23 \
    -m app.wecom --db /app/data/deal_monitor.db --cancel-pending
  # 另可按需只取消未发雷达任务 / BLB 公开任务（Python 一行命令，不删已写历史）：
  docker compose run --rm --no-deps --entrypoint python3 deal-monitor:1.1.23 -c \
    "from app.db import cancel_steal_tasks, cancel_below_lower_bound_public_tasks; print('radar', cancel_steal_tasks('/app/data/deal_monitor.db', reason='operator_stop', channel='all'), 'blb', cancel_below_lower_bound_public_tasks('/app/data/deal_monitor.db', reason='operator_stop'))"
  # 确认输出 remaining_pending_sending 为 0 后，再切回上一版镜像（v1.1.19）启动核心
  ```
  已经提交给企业微信的外部请求无法撤回；回退只保证本机不再继续重试或投递。

### 第三方使用说明

本项目用于个人价格参考与记账，与第三方平台无隶属关系。活动、地域、会员和赠金条件以结算页为准。托管脚本由线报酷提供，`xianbao-pusher` 镜像在构建时从[官方来源](https://new.xianbao.fun/zb_users/plugin/xbpush/client/xianbao_push.py)下载并按 SHA-256 校验，仓库不包含其源码；本项目也不发布内含该脚本的预构建镜像。第三方代码、图文及商标的权利不随本项目许可转移；调用公开接口要遵循平台规则和限流要求，勿批量抓取、公开转发订单信息或擅自再分发图片和托管镜像。[线报酷接口说明](https://new.xianbao.fun/docs/api) · [什么值得买站点声明](https://www.smzdm.com/)

### 许可

本项目自有代码与文档采用 **MIT License**（见 [`LICENSE`](LICENSE)）。第三方脚本、站点图文、商标与活动内容的权利归各自权利人所有，不随本项目 MIT 许可转移；开启图片卡片或对外分发前请自行确认授权与平台规则。
