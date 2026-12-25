/**
 * 晚安计划 · 抽卡翻信 —— 唯一数据入口
 * 全部 28 张定稿卡片来自 ./goodnight-content.js（两晚交换晚安 10 + 官方来信 16 + 晚次主题 2）。
 * 其余字段仅控制卡包外观与稀有度光环，原仓库角色名与品牌文案已全部替换。
 */

import { GOODNIGHT_CARD_POOL, buildRemoteCardPool } from './goodnight-content.js';

export const PACK_BRAND = {
  logo: '晚安计划',
  seriesCode: 'GOODNIGHT · ARCHIVE',
  tearHint: '◀ 撕开今晚的信 ⟶',
  footerLeft: '全国高校自媒体联盟 · 跨年特别企划 2027',
  footerRight: '每次拆 1 张晚安信',
  microSpec: '自选卡包 · 单抽翻信 · 28 封晚安信',
  backHeadline: '28 封定稿晚安信\n每一封，都写给今晚的你',
  backSpec: 'GOODNIGHT PLAN · 28 LETTERS',
};

export const PACK_THEMES = [
  { name: 'LAVENDER', code: 'LAV-01', color: '#6e5f8c', highlight: '#c9bcd9', shadow: '#2b2340' },
  { name: 'PLUM', code: 'PLM-02', color: '#8d6c77', highlight: '#efd4bf', shadow: '#2b1d28' },
  { name: 'DUSK', code: 'DSK-03', color: '#5c4c82', highlight: '#b594ff', shadow: '#1a132c' },
  { name: 'VERMILION', code: 'VRM-04', color: '#b34b53', highlight: '#ffb3a7', shadow: '#3d0e16' },
  { name: 'INK', code: 'INK-05', color: '#2b2340', highlight: '#8b76b0', shadow: '#120d1e' },
  { name: 'AMBER', code: 'AMB-06', color: '#a97b3d', highlight: '#ffe1ad', shadow: '#3a2610' },
];

// 稀有度视觉与悬念光环定义（浅紫 / 朱红 / 金棕点缀）
export const RARITY_META = {
  common: { rank: 1, aura: 'rgba(180, 195, 220, 0.0)', shockColor: '#ffffff', autoFlip: true },
  rare: { rank: 2, aura: '#9b8cff', shockColor: '#b594ff', autoFlip: false },
  holo: { rank: 3, aura: '#c9a6ff', shockColor: '#d8c7ff', autoFlip: false },
  ultra: { rank: 4, aura: '#d4af5a', shockColor: '#ffd98a', autoFlip: false },
  secret: { rank: 5, aura: '#e07a8c', shockColor: '#ff9fae', autoFlip: false },
};

// 卡包封面的装饰吉祥物（MIT 角色素材，非品牌字标）
export const MASCOT_CONFIG = {
  image: 'assets/characters/mascot.png',
  eyeLeft: { x: 37.5, y: 45.5, size: 7.4 },
  eyeRight: { x: 54.5, y: 44.5, size: 7.4 },
  mouth: { x: 46.2, y: 52.5, width: 7.2 },
  sweat: { x: 63.0, y: 34.0, width: 6.2 },
};

/* ---------- 卡池：只读拉取 PluginGoodnight 的真实数据（失败/为空回退内置 28 张） ---------- */
async function loadRemotePool() {
  try {
    // 本文件位于 /cardflip/src/ 下，接口在 /cardflip/api/cards，故用 ../api/cards
    const res = await fetch(new URL('../api/cards', import.meta.url), { headers: { accept: 'application/json' } });
    if (!res.ok) return null;
    const data = await res.json();
    const cards = buildRemoteCardPool(Array.isArray(data?.cards) ? data.cards : []);
    return cards.length ? cards : null;
  } catch (err) {
    console.warn('[cardflip] 远程卡池不可用，回退内置 28 张：', err && err.message ? err.message : err);
    return null;
  }
}

const remotePool = await loadRemotePool();

export const CARD_SOURCE = remotePool ? 'goodnight' : 'builtin';
export const CARD_POOL = remotePool || GOODNIGHT_CARD_POOL;

/* ---------- 抽卡规则与额度（后端 /api/state，前端回退默认） ---------- */
const DEVICE_KEY = 'cardflip.deviceId';

/** 客户端设备标识：首次生成 UUID 存 localStorage（设备 + 服务端 IP 双保险）。 */
export function deviceId() {
  try {
    let id = localStorage.getItem(DEVICE_KEY);
    if (!id) {
      id = 'dev-' + Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
      localStorage.setItem(DEVICE_KEY, id);
    }
    return id;
  } catch {
    return 'dev-' + Math.random().toString(36).slice(2, 10);
  }
}

/** 读取抽卡规则（失败/无后端时回退：不限次、可重复）。 */
export async function loadDrawState() {
  try {
    // 必须带 device：服务端按 device（回退 IP）统计额度，
    // 不带的话查的是 IP 的额度，而上报记在 device 上 ⇒ 永远显示没用完
    const url = new URL('../api/state', import.meta.url);
    url.searchParams.set('device', deviceId());
    const res = await fetch(url, { headers: { accept: 'application/json' }, cache: 'no-store' });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  }
}

/** 上报一次抽卡（扣减每日额度）；无后端时静默忽略。返回最新 state 或 null。 */
export async function recordDraw(cardId) {
  const device = deviceId();
  // Halo 的 Spring Security CSRF filter 只拦 POST/PUT/PATCH/DELETE，
  // 自定义路由 POST /cardflip/api/record 会被拦成 403 ⇒ 每日额度永远扣不上。
  // 因此上报走 GET（不拦截）：GET /cardflip/api/record?device=..&cardId=..
  const url = new URL('../api/record', import.meta.url);
  url.searchParams.set('device', device);
  url.searchParams.set('cardId', cardId);
  try {
    const res = await fetch(url, { headers: { accept: 'application/json' }, cache: 'no-store' });
    if (!res.ok) {
      console.warn('[cardflip] 抽卡上报失败：HTTP', res.status);
      return null;
    }
    return await res.json();
  } catch (err) {
    console.warn('[cardflip] 抽卡上报失败：', err && err.message ? err.message : err);
    return null;
  }
}

// 4 个互斥卡包覆盖全部 28 张定稿晚安信，首页自选
const BUILTIN_PACKS = [
  {
    id: 'night1-exchange',
    name: '晚安信卡包',
    subtitle: '6 张晚安信',
    theme: PACK_THEMES[0],
    ids: ['n1-card-1', 'n1-card-2', 'n1-card-3', 'n1-card-4', 'n1-card-5', 'theme-night-1'],
  },
  {
    id: 'night1-letters',
    name: '晚安信卡包',
    subtitle: '8 张晚安信',
    theme: PACK_THEMES[1],
    ids: ['n1-letter-1', 'n1-letter-2', 'n1-letter-3', 'n1-letter-4', 'n1-letter-5', 'n1-letter-6', 'n1-letter-7', 'n1-letter-8'],
  },
  {
    id: 'night2-exchange',
    name: '晚安信卡包',
    subtitle: '6 张晚安信',
    theme: PACK_THEMES[2],
    ids: ['n2-card-1', 'n2-card-2', 'n2-card-3', 'n2-card-4', 'n2-card-5', 'theme-night-2'],
  },
  {
    id: 'night2-letters',
    name: '晚安信卡包',
    subtitle: '8 张晚安信',
    theme: PACK_THEMES[3],
    ids: ['n2-letter-1', 'n2-letter-2', 'n2-letter-3', 'n2-letter-4', 'n2-letter-5', 'n2-letter-6', 'n2-letter-7', 'n2-letter-8'],
  },
];


/** 按远程卡池动态分组建包：每晚分「交换晚安」「官方来信」两组，互斥覆盖全部卡 */
function buildPacksFromPool(pool) {
  const packs = [];
  let cursor = 0;
  for (const night of [1, 2]) {
    const label = night === 1 ? '第一晚' : '第二晚';
    const scoped = pool.filter((c) => String(c.night || '').includes(label));
    const exchange = scoped.filter((c) => c.kind === 'exchange');
    const letters = scoped.filter((c) => c.kind === 'letter');
    if (exchange.length) {
      packs.push({
        id: `night${night}-exchange`,
        name: '晚安信卡包',
        subtitle: `${exchange.length} 张晚安信`,
        theme: PACK_THEMES[cursor % PACK_THEMES.length],
        ids: exchange.map((c) => c.id),
      });
      cursor += 1;
    }
    if (letters.length) {
      packs.push({
        id: `night${night}-letters`,
        name: '晚安信卡包',
        subtitle: `${letters.length} 张晚安信`,
        theme: PACK_THEMES[cursor % PACK_THEMES.length],
        ids: letters.map((c) => c.id),
      });
      cursor += 1;
    }
  }
  return packs.length ? packs : BUILTIN_PACKS;
}

export const PACKS = remotePool ? buildPacksFromPool(remotePool) : BUILTIN_PACKS;
