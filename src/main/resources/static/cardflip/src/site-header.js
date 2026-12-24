/**
 * 全站 header 运行时注入
 * ------------------------------------------------------------------
 * cardflip 是 Halo 插件页（WebFlux 静态路由，不经过主题 Thymeleaf），
 * 拿不到主题的 site-header fragment。这里在页面加载后 fetch 站点真实
 * 页面的 .nh-hd-shell（含 .nh-hd 导航），注入到页面顶部容器，让 header
 * 与站点其它页面完全一致（菜单/logo/链接/CTA 均来自站点真实配置）。
 *
 * 依赖 src/site-header.css（从 theme-nucma home-hero.css 提取的 .nh-* 精简样式）。
 * 本地 halo 与线上同源：fetch 相对路径 "/" 即可，无需区分环境。
 */
export async function injectSiteHeader(containerSel = '.site-header') {
  const container = document.querySelector(containerSel);
  if (!container) return false;

  // 注入失败才显示静态兜底（默认隐藏，避免加载瞬间先闪一下旧的 header）
  const showFallback = () => container.classList.add('site-header--fallback');

  try {
    const res = await fetch('/', { headers: { accept: 'text/html' }, credentials: 'same-origin' });
    if (!res.ok) { showFallback(); return false; }
    const html = await res.text();
    const doc = new DOMParser().parseFromString(html, 'text/html');

    // 取真实 header 外壳（内页 sticky shell，站点各页面共用同一份）
    const shell = doc.querySelector('.nh-hd-shell--page, .nh-hd-shell, .nh-hd');
    if (!shell) { showFallback(); return false; }

    // 克隆进隔离宿主：外层 .nh-hd-host 提供 --nh-* 变量作用域与深色切换
    container.replaceChildren();
    container.classList.add('nh-hd-host');
    container.dataset.theme = 'dark'; // cardflip 舞台是深色，header 文字翻白、透明底

    const host = document.createElement('div');
    host.className = 'nh nh-hd-shell nh-hd-shell--page nh--p42r nh--hd-plain nav-align-right';
    host.style.minHeight = '0';
    host.append(shell.cloneNode(true));
    container.append(host);

    // 隐藏真实 header 自带的工具区（搜索/日夜切换/用户图标）——cardflip 右上角已有自己的
    // 工具簇（晚安信册 + 静音），避免日夜切换图标重复出现两次。
    for (const tools of host.querySelectorAll('.nh-tools')) tools.style.display = 'none';

    // 深色下 header 透明叠加：去掉内页壳的白底/下边框
    container.dataset.theme = 'dark';

    // 测量真实 header 高度，供右上角工具簇（.top-bar）避开 header 定位用
    requestAnimationFrame(() => {
      const h = container.getBoundingClientRect().height;
      if (h > 0) {
        document.documentElement.style.setProperty('--site-header-h', `${Math.round(h)}px`);
      }
    });
    return true;
  } catch (err) {
    console.warn('[cardflip] 站点 header 注入失败，保留静态兜底：', err && err.message ? err.message : err);
    showFallback();
    return false;
  }
}
