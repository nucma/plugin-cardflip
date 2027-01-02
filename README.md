# plugin-cardflip

> **已并入 `plugin-goodnight`（0.0.59 起）**：抽卡翻信的后端、静态资源、后台管理页与权限已迁移到晚安插件，本仓库仅保留历史源码与旧版本记录；新部署请直接安装 `plugin-goodnight`，无需再安装本插件。现网抽卡相关修复以 `plugin-goodnight` 为准；本独立仓 1.2.4 起仅作同源归档同步，1.2.6 为归档只读同步版，不再单独部署，也不再宣称与现网完全一致。

Halo 2.27+ 插件：`cardflip` 抽卡翻信互动页的数据与静态资源后端。

## 功能

- 卡包抽卡、每日次数限制、卡片收录与抽卡记录，记录独立存放于 ConfigMap `cardflip-draw-records`。
- 数据只读来自 `PluginGoodnight` 的晚安信与交换晚安，不修改其任何数据。
- 页面由主题模板「抽卡翻信」（`theme-nucma` 的 `page_cardflip.html`）渲染，单页地址 `/cardflip`；插件只提供 `/cardflip/src/*`、`/cardflip/assets/*` 与 `/cardflip/api/*`。
- 后台设置分「抽卡」「前台文案」两组，存于 `plugin-cardflip-configmap`；修改后前台即时生效。

## 安装

- Halo 要求 `>=2.27.0`，并需启用 `plugin-goodnight` 与 `theme-nucma 0.2.48+`。
- 现网请勿安装本独立包；历史部署使用 `plugin-cardflip-1.2.7.jar`（仅作归档），启用后在「外观 → 页面」使用「抽卡翻信」模板创建 `/cardflip` 单页。

## 接口

| 接口 | 用途 |
|---|---|
| `GET /cardflip/api/cards` | 只读卡池（仅已确认公开 `SENT` 的交换晚安，不含报名 UUID） |
| `GET /cardflip/api/state` | 当前身份抽卡规则与当天已用额度 |
| `POST /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/records` | 抽卡上报（服务端按 IP 校验额度、卡池与幂等键） |
| `POST /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/my-card` | 按邮箱查本人卡（邮箱走请求体，限流） |

## 版本

当前 `1.2.7`（归档只读同步版），详见 `CHANGELOG.md` 与 `更新日志.md`。
