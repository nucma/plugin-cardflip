# plugin-cardflip

Halo 2.27+ 插件：`cardflip` 抽卡翻信互动页的数据与静态资源后端。

## 功能

- 卡包抽卡、每日次数限制、卡片收录与抽卡记录，记录独立存放于 ConfigMap `cardflip-draw-records`。
- 数据只读来自 `PluginGoodnight` 的晚安信与交换晚安，不修改其任何数据。
- 页面由主题模板「抽卡翻信」（`theme-nucma` 的 `page_cardflip.html`）渲染，单页地址 `/cardflip`；插件只提供 `/cardflip/src/*`、`/cardflip/assets/*` 与 `/cardflip/api/*`。
- 后台设置分「抽卡」「前台文案」两组，存于 `plugin-cardflip-configmap`；修改后前台即时生效。

## 安装

- Halo 要求 `>=2.27.0`，并需启用 `plugin-goodnight` 与 `theme-nucma 0.2.48+`。
- 后台「插件 → 安装」上传 `plugin-cardflip-1.0.1.jar`，启用后在「外观 → 页面」使用「抽卡翻信」模板创建 `/cardflip` 单页。

## 接口

| 接口 | 用途 |
|---|---|
| `GET /cardflip/api/record` | 前台抽卡上报（不拦截 CSRF） |
| `POST /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/records` | 标准记录写入入口 |
| `GET /cardflip/api/settings-raw` | 设置诊断（Jackson 合法 JSON） |
| `GET /cardflip/api/settings-rebuild` | 按两组默认值重建设置 |

## 版本

当前 `1.0.1`，详见 `CHANGELOG.md` 与 `更新日志.md`。
