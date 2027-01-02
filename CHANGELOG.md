# 更新日志

## 1.2.7 · 2027-01-02（第六轮总表归档同步）

*影响面：与 `plugin-goodnight` 内置抽卡同源同步；现网运行晚安插件内置抽卡，本独立仓保持停用归档。*
- 【高】HALO-122/322：删除确定性 `receiptCodeOf`，改 `SecureRandom` 16 位随机凭证，只存 SHA-256 哈希并常量时间比对；`buildOwnCard` 本人卡免 SENT/同意过滤且不输出 UUID。HALO-118/119：6000 身份上限超限只拒新身份不淘汰，单 ConfigMap 乐观锁增量写。
- 【中】HALO-326/327/328：`RateWindow` 到期重置 `start/count`；`q|` 新旧键并存并集与 legacy 损坏隔离；额度校验不低于明细、空白/小于明细明确报错不回满；HALO-242：资产缓存单飞锁与 `put` 扣旧值；无 nonce 上报直接拒绝。
- 【低】HALO-120/124/125/126/127/128/129/131/132/178/179/287/292/294：归档口径对齐与说明同步。
- 【验证】`./gradlew test` 42 项全绿。

## 1.2.6 · 2027-01-01（第五轮复检 · 归档只读同步）

*影响面：与 `plugin-goodnight` 内置抽卡同源同步；现网运行晚安插件内置抽卡，本独立仓保持停用归档，不再单独部署，也不宣称与现网完全一致。*
- 【中】`CardFlipDrawStore` 的 `dedup|`/`q|` 独立于明细，state/record 用 `usedToday` 计数；身份键迁移兼容旧 `acct+IP` 键并持久化；损坏记录隔离与后台 DELETE `/draw-records/bad` 修复通道。
- 【中】`my-card` 加回执防伪码 `receiptCode`；卡池缓存 Watcher 可释放且仅活跃时失效；静态资产 16MB 总量上限与字体 MIME；后台坏记录清理 RBAC。
- 【小】`plugin.yaml` 补 `pluginDependencies: PluginGoodnight >=0.0.59`（不改名、无上界属平台约束）；README 同步归档停发版口径与 jar 名；36 个单测与 UI 构建全通过。

## 1.2.5 · 2027-01-01（第四轮复检总表 · 归档同步）

*影响面：与 `plugin-goodnight` 内置抽卡模块行为对齐；现网运行的是晚安插件内置抽卡，本独立仓保持停用归档。*
- 【高】`CardFlipDrawStore` 全面改为按日分片 + 单实体乐观锁增量写，解析/nonce 损坏抛错绝不按空覆盖，保留旧 ConfigMap 当日继承与 7 日分片清理。
- 【中】`exchangeSelected` 严格 true-only；`my-card` 增加邮箱维度限流 `my-card-email:` 3/分钟；额度键 `q|`、活动键 `act|`、明细 `v2|`、幂等 `idem|` 分离，淘汰只清过期明细与活动键，绝不淘汰当日额度与幂等键。
- 【中】卡池 15s 缓存加 Signup Watcher 即时失效与公开 `invalidateSignupCache` 钩子；静态资源 LRU 128/4MB，HTML noCache；登录身份按 `acct-SHA256`、匿名按服务端可信 IP 计数。
- 【小】CI 去掉非冻结兜底并新增 `ui/pnpm-lock.yaml`，`pnpm install --frozen-lockfile --offline` 实测通过；28 个单测全绿。

## 1.2.4 · 2027-01-01（第三轮复检总表 · 归档同步）

*影响面：与 `plugin-goodnight` 内置抽卡模块行为对齐；现网运行的是晚安插件内置抽卡，本独立仓保持停用归档。*
- 【高】累计统计区分「未初始化 / 数据损坏 / 读取失败」，损坏与读失败不再用今日记录回填覆盖真实历史总数；后台显示「未知/数据异常」。
- 【高】卡池仅公开同意交换的 `SENT` 寄语，不返回报名 UUID；`my-card` 增加 IP 与邮箱限流；静态资源路径解码+规范化防穿越并缓存。
- 【中】抽卡记录按日分片 ConfigMap，nonce 与抽卡记录在同一乐观锁快照持久化、重启与多实例共享；额度状态加载失败 fail-closed。
- 【中】后台配置白名单落盘、严格布尔校验、错误脱敏；补全 `useJUnitPlatform()` 与 CI 门禁（23 个单测全绿）。
- 【小】统一 README/更新日志口径：抽卡并入 `plugin-goodnight` 自 `0.0.59` 起，本仓自 1.2.2 起归档停更。

## 1.2.3 · 2027-01-01（独立仓归档版收尾）

- 静态资源补齐 woff/woff2/ttf/otf 字体 MIME，拒绝含反斜杠的资源路径；`cards` 与 `state` 异常统一返回结构化错误提示，不再回显异常原文。
- 补齐 `gradlew.bat` 并恢复 `gradlew` 可执行位，与晚安插件内置抽卡保持同等防护。
## 1.2.2 · 2027-01-01（并入晚安计划前的最终独立版）

- **本插件已并入 `plugin-goodnight`（0.0.59 起）**：抽卡后端、静态资源、后台管理页与权限已迁入晚安插件，本版是独立仓库的最后一个版本，仅作历史归档；新部署直接安装 `plugin-goodnight`，已部署站点升级晚安插件后停用并卸载本插件，抽卡记录与统计零迁移。
- 安全与稳定性加固（与晚安插件内置抽卡模块同源）：下线匿名调试路由与 GET 写副作用；抽卡上报改 POST + nonce 幂等 + IP 限流；卡池不返回报名 UUID；抽卡记录读失败不按空表回写；卡 id 按报名实体名 SHA-256 稳定派生；`my-card` 按 `spec.email` 索引查询；首次安装 ConfigMap 不存在时按空处理。
- 版本号 `1.2.1` → `1.2.2`。

## 1.0.1 · 2026-12-25

- 后台设置页空白修复：设置改存插件自身 `plugin-cardflip-configmap`，「抽卡」「前台文案」两组均可显示、保存并即时生效。
- 抽卡记录独立存放于 `cardflip-draw-records`，避免后台保存设置时清空当日抽卡次数。
- 抽卡页面交回主题模板渲染，插件仅提供 API 与静态资源；卡包陈列、拆包翻牌与按钮样式对齐成员工作证。
- 抽卡上报改走不拦截的 `GET /cardflip/api/record`，并新增标准 `POST .../PluginCardFlip/records` 入口修复每日额度未扣减。

详见 `更新日志.md`。
