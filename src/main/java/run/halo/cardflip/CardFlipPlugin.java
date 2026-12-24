package run.halo.cardflip;

import org.springframework.stereotype.Component;
import run.halo.app.plugin.BasePlugin;
import run.halo.app.plugin.PluginContext;

/**
 * 晚安计划 · 抽卡翻信（独立插件）。只提供 /cardflip 页面与只读数据接口，
 * 不注册任何 Extension 写操作，不修改 PluginGoodnight 的数据。
 */
@Component
public class CardFlipPlugin extends BasePlugin {

    public CardFlipPlugin(PluginContext pluginContext) {
        super(pluginContext);
    }
}
