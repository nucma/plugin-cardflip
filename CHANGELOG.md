# 更新日志

## 1.0.1 · 2026-12-25

- 后台设置页空白修复：设置改存插件自身 `plugin-cardflip-configmap`，「抽卡」「前台文案」两组均可显示、保存并即时生效。
- 抽卡记录独立存放于 `cardflip-draw-records`，避免后台保存设置时清空当日抽卡次数。
- 抽卡页面交回主题模板渲染，插件仅提供 API 与静态资源；卡包陈列、拆包翻牌与按钮样式对齐成员工作证。
- 抽卡上报改走不拦截的 `GET /cardflip/api/record`，并新增标准 `POST .../PluginCardFlip/records` 入口修复每日额度未扣减。

详见 `更新日志.md`。
