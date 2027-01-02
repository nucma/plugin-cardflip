package run.halo.cardflip;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import static run.halo.app.extension.index.query.Queries.equal;

import run.halo.app.extension.AbstractExtension;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Extension;
import run.halo.app.extension.GVK;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.Watcher;

/**
 * 抽卡翻信页 + 只读/上报接口。
 *
 * <ul>
 *   <li>GET /cardflip              → 主题模板渲染的单页（本路由不匹配，交给内容路由）</li>
 *   <li>GET /cardflip/**           → 页面静态资源（src/*.js、src/styles.css、assets/**）</li>
 *   <li>GET /cardflip/api/cards    → 从 PluginGoodnight 只读拉取已确认公开的交换晚安卡池</li>
 *   <li>GET /cardflip/api/state    → 当前身份抽卡规则与已用额度</li>
 * </ul>
 *
 * <p>写操作统一走 {@link CardFlipPublicEndpoint} 的 {@code /apis/...} 前缀 POST 路由，
 * 避免 GET 副作用与 Spring Security CSRF 拦截；额度身份由服务端 IP（及可选登录账号）归一，
 * 不接受客户端自报 device。PluginGoodnight 缺失/停用时只读接口优雅降级而不返回 500。</p>
 */
@Component
public class CardFlipRouter implements RouterFunction<ServerResponse>, AutoCloseable {

    private static final String PREFIX = "/cardflip";
    private static final String BASE_DIR = "static/cardflip/";
    private static final String BASE_TAG = "<base href=\"/cardflip/\">";
    /**
     * 回执随机凭证：明文仅在回执同源发放时返回一次，服务端只存 SHA-256 哈希。
     * 优先读取 Signup 注解（与回执同源写入），否则读本插件独立 ConfigMap；
     * 不再从报名时间戳推导，知道报名时间也无法算出凭证（HALO-322）。
     */
    static final String RECEIPT_HASH_ANNOTATION = "goodnight.plugin.halo.run/receipt-code-hash";
    static final String RECEIPT_CODE_CM = "cardflip-receipt-codes";
    private static final String RECEIPT_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    private static final int RECEIPT_CODE_LEN = 16;
    private static final SecureRandom RECEIPT_RANDOM = new SecureRandom();

    private static final Map<String, MediaType> MEDIA_TYPES = Map.ofEntries(
        Map.entry("html", MediaType.TEXT_HTML),
        Map.entry("css", MediaType.valueOf("text/css")),
        Map.entry("js", MediaType.valueOf("text/javascript")),
        Map.entry("mjs", MediaType.valueOf("text/javascript")),
        Map.entry("json", MediaType.APPLICATION_JSON),
        Map.entry("svg", MediaType.valueOf("image/svg+xml")),
        Map.entry("png", MediaType.IMAGE_PNG),
        Map.entry("jpg", MediaType.IMAGE_JPEG),
        Map.entry("jpeg", MediaType.IMAGE_JPEG),
        Map.entry("webp", MediaType.valueOf("image/webp")),
        Map.entry("gif", MediaType.IMAGE_GIF),
        Map.entry("ico", MediaType.valueOf("image/x-icon")),
        Map.entry("woff", MediaType.valueOf("font/woff")),
        Map.entry("woff2", MediaType.valueOf("font/woff2")),
        Map.entry("ttf", MediaType.valueOf("font/ttf")),
        Map.entry("otf", MediaType.valueOf("font/otf"))
    );

    /** 报名卡池短时缓存，避免每次请求全量扫 Signup；上限 15 秒，报名撤回/新增/修改时由 Watcher 即时失效。 */
    private static final Duration SIGNUP_CACHE_TTL = Duration.ofSeconds(15);
    /** 静态资源内容与 ETag 缓存：按访问顺序 LRU + 单文件/条目/总字节上限，避免无界增长。 */
    private static final int MAX_ASSET_CACHE_ENTRIES = 128;
    private static final int MAX_ASSET_CACHE_BYTES = 4 * 1024 * 1024;
    private static final int MAX_ASSET_CACHE_TOTAL_BYTES = 16 * 1024 * 1024;
    private static final Logger log = LoggerFactory.getLogger(CardFlipRouter.class);
    private volatile SignupCache signupCache;
    private volatile LetterCountCache letterCountCache;
    private final Map<String, CachedAsset> assetCache = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<String, Object> assetLocks = new ConcurrentHashMap<>();
    private int assetCacheBytes;
    /** 总字节上限（可测注入点，默认 16MB）。 */
    int assetCacheTotalLimit = MAX_ASSET_CACHE_TOTAL_BYTES;
    private final SignupCacheWatcher watcher;

    /** 简单固定窗口限流：各接口按 IP 分桶，防脚本高频刷取。 */
    private final Map<String, RateWindow> rateWindows = new ConcurrentHashMap<>();

    private record SignupCache(List<SignupView> signups, long expiresAt) {
        boolean isValid() {
            return System.currentTimeMillis() < expiresAt;
        }
    }

    private record LetterCountCache(long count, long expiresAt) {
        boolean isValid() {
            return System.currentTimeMillis() < expiresAt;
        }
    }

    private record CachedAsset(byte[] bytes, String etag) {
    }

    /** 固定窗口限流：窗口到期时重置起点与计数，避免运行 60 秒后只清零计数导致限流永久失效（HALO-326）。 */
    static final class RateWindow {
        private static final long WINDOW_MS = 60_000L;
        private long start;
        private int count;

        RateWindow() {
            this(System.currentTimeMillis());
        }

        RateWindow(long start) {
            this.start = start;
        }

        synchronized boolean tryAcquire(int limit) {
            return tryAcquire(limit, System.currentTimeMillis());
        }

        synchronized boolean tryAcquire(int limit, long now) {
            if (now - start >= WINDOW_MS) {
                start = now;
                count = 0;
            }
            if (count >= limit) {
                return false;
            }
            count++;
            return true;
        }

        synchronized boolean isExpired(long now) {
            return now - start >= WINDOW_MS;
        }
    }

    private final ReactiveExtensionClient client;
    private final CardFlipSetting setting;
    private final CardFlipDrawStore drawStore;
    private final CardFlipStatsStore statsStore;

    private final RouterFunction<ServerResponse> delegate;

    public CardFlipRouter(ReactiveExtensionClient client, CardFlipSetting setting, CardFlipDrawStore drawStore,
                          CardFlipStatsStore statsStore) {
        this.client = client;
        this.setting = setting;
        this.drawStore = drawStore;
        this.statsStore = statsStore;
        this.watcher = new SignupCacheWatcher(this::invalidateSignupCache);
        try {
            client.watch(watcher);
        } catch (Exception e) {
            log.warn("注册报名变更监听失败，卡池缓存仅按 TTL 失效: {}", e.toString());
        }
        this.delegate = RouterFunctions.route()
            .GET(PREFIX + "/api/cards", this::cards)
            .GET(PREFIX + "/api/state", this::state)
            .GET(PREFIX + "/**", this::asset)
            .build();
    }

    /** Spring bean 销毁（插件停用/重载）时注销 Watcher，避免累积旧 Router 引用。 */
    @Override
    public void close() {
        watcher.dispose();
        invalidateSignupCache();
        synchronized (assetCache) {
            assetCache.clear();
            assetCacheBytes = 0;
        }
        assetLocks.clear();
        rateWindows.clear();
    }

    SignupCacheWatcher watcher() {
        return watcher;
    }

    /** 报名撤回/新增/修改时立即失效卡池与来信计数缓存，避免最长 15 秒的公开延迟。 */
    public void invalidateSignupCache() {
        signupCache = null;
        letterCountCache = null;
    }

    /** 监听 Goodnight Signup 变更并即时失效卡池缓存（HALO-242 / HALO-287）。 */
    static final class SignupCacheWatcher implements Watcher {

        private final Runnable onInvalidate;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Runnable disposeHook;

        private SignupCacheWatcher(Runnable onInvalidate) {
            this.onInvalidate = onInvalidate;
        }

        @Override
        public void onAdd(Extension extension) {
            if (!isDisposed() && isSignup(extension)) {
                onInvalidate.run();
            }
        }

        @Override
        public void onUpdate(Extension oldExtension, Extension newExtension) {
            if (!isDisposed() && isSignup(newExtension)) {
                onInvalidate.run();
            }
        }

        @Override
        public void onDelete(Extension extension) {
            if (!isDisposed() && isSignup(extension)) {
                onInvalidate.run();
            }
        }

        @Override
        public void registerDisposeHook(Runnable hook) {
            if (isDisposed()) {
                if (hook != null) {
                    hook.run();
                }
                return;
            }
            this.disposeHook = hook;
        }

        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Runnable hook = disposeHook;
                if (hook != null) {
                    hook.run();
                }
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

        private static boolean isSignup(Extension extension) {
            return extension instanceof SignupView
                || (extension != null
                    && "Signup".equals(extension.getKind())
                    && "goodnight.plugin.halo.run/v1alpha1".equals(extension.getApiVersion()));
        }
    }

    @Override
    public Mono<HandlerFunction<ServerResponse>> route(ServerRequest request) {
        // 前台页 /cardflip 由主题模板「抽卡翻信」渲染的单页接管。
        // 插件路由优先级高于 Halo 内容路由，这里必须「不匹配」精确路径 /cardflip。
        if (PREFIX.equals(request.path())) {
            return Mono.empty();
        }
        return delegate.route(request);
    }

    /* ---------------- 静态资源 ---------------- */

    private Mono<ServerResponse> asset(ServerRequest request) {
        var path = request.path();
        var relative = path.length() > PREFIX.length() ? path.substring(PREFIX.length()) : "/";
        while (relative.startsWith("/")) {
            relative = relative.substring(1);
        }
        if (relative.isEmpty() || "index.html".equals(relative) || !isSafeRelativePath(relative)) {
            return ServerResponse.notFound().build();
        }
        final var rel = relative;
        final var mediaType = mediaTypeOf(rel);
        // HTML 只允许协商缓存，避免发版后 public 长缓存滞留旧页面；静态资源按 ETag 缓存 1 小时。
        final var cacheControl = MediaType.TEXT_HTML.equals(mediaType)
            ? CacheControl.noCache()
            : CacheControl.maxAge(Duration.ofHours(1)).cachePublic();
        return Mono.fromCallable(() -> loadAsset(BASE_DIR + rel))
            .subscribeOn(Schedulers.boundedElastic())
            .flatMap(asset -> {
                String ifNoneMatch = request.headers().firstHeader("If-None-Match");
                if (ifNoneMatch != null && ifNoneMatch.contains(asset.etag())) {
                    return ServerResponse.status(HttpStatus.NOT_MODIFIED)
                        .eTag(asset.etag())
                        .cacheControl(cacheControl)
                        .build();
                }
                return ServerResponse.ok()
                    .contentType(mediaType)
                    .eTag(asset.etag())
                    .cacheControl(cacheControl)
                    .bodyValue(asset.bytes());
            })
            .onErrorResume(e -> ServerResponse.notFound().build());
    }

    /** 规范化路径后校验前缀，拒绝字面与编码的 ../、反斜杠、NUL 等穿越变体。 */
    static boolean isSafeRelativePath(String rawRelative) {
        if (rawRelative == null || rawRelative.isEmpty()) {
            return false;
        }
        String lower = rawRelative.toLowerCase(Locale.ROOT);
        if (lower.contains("..") || lower.contains("\\") || lower.contains("%2e")
            || lower.contains("%2f") || lower.contains("%5c") || lower.contains("\0")) {
            return false;
        }
        String decoded;
        try {
            decoded = URLDecoder.decode(rawRelative, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return false;
        }
        if (decoded.isEmpty() || decoded.startsWith("/") || decoded.contains("..")
            || decoded.contains("\\") || decoded.contains("\0")) {
            return false;
        }
        Path base = Path.of(BASE_DIR).normalize();
        Path target = base.resolve(decoded).normalize();
        return target.startsWith(base) && !target.equals(base);
    }

    /** 按资源路径单飞加载并缓存，避免并发重复读盘与总字节重复计数（HALO-242）。 */
    private CachedAsset loadAsset(String classpathLocation) throws java.io.IOException {
        synchronized (assetLocks.computeIfAbsent(classpathLocation, ignored -> new Object())) {
            CachedAsset cached;
            synchronized (assetCache) {
                cached = assetCache.get(classpathLocation);
            }
            if (cached != null) {
                return cached;
            }
            byte[] bytes;
            if (MediaType.TEXT_HTML.equals(mediaTypeOf(
                classpathLocation.substring(classpathLocation.lastIndexOf('/') + 1)))) {
                bytes = readText(classpathLocation).getBytes(StandardCharsets.UTF_8);
            } else {
                bytes = readBytes(classpathLocation);
            }
            String etag = "\"" + shortHash(new String(bytes, StandardCharsets.ISO_8859_1)) + "\"";
            var asset = new CachedAsset(bytes, etag);
            if (bytes.length <= MAX_ASSET_CACHE_BYTES) {
                synchronized (assetCache) {
                    CachedAsset previous = assetCache.put(classpathLocation, asset);
                    if (previous != null) {
                        assetCacheBytes -= previous.bytes().length;
                    }
                    assetCacheBytes += bytes.length;
                    evictAssetCache();
                }
            }
            return asset;
        }
    }

    /** 按 LRU 淘汰，保证条目数、单文件与总字节缓存均有上界（HALO-242）。 */
    private void evictAssetCache() {
        while (!assetCache.isEmpty()
            && (assetCache.size() > MAX_ASSET_CACHE_ENTRIES
                || assetCacheBytes > assetCacheTotalLimit)) {
            String oldest = assetCache.keySet().iterator().next();
            CachedAsset removed = assetCache.remove(oldest);
            if (removed != null) {
                assetCacheBytes -= removed.bytes().length;
            }
        }
    }

    /** 供单测断言资产缓存总字节有界。 */
    int assetCacheEntryCount() {
        synchronized (assetCache) {
            return assetCache.size();
        }
    }

    int assetCacheTotalBytes() {
        synchronized (assetCache) {
            return assetCacheBytes;
        }
    }

    /* ---------------- 只读数据接口 ---------------- */

    private Mono<ServerResponse> cards(ServerRequest request) {
        String ip = ClientIpUtils.of(request);
        if (!rateAllowed("cards:" + ip, 60)) {
            return degradeCards("请求过于频繁，请稍后重试");
        }
        return Mono.zip(letterCount(), signups())
            .map(tuple -> assemble(tuple.getT1(), tuple.getT2()))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(e -> {
                LoggerFactory.getLogger(CardFlipRouter.class)
                    .warn("卡池加载降级（PluginGoodnight 可能缺失或停用）: {}", e.toString());
                return degradeCards("卡池暂不可用，请稍后重试");
            });
    }

    private Mono<ServerResponse> degradeCards(String message) {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("error", message, "cards", List.of(), "degraded", true));
    }

    /** 返回抽卡规则 + 当天已用次数 + 已抽卡片 id（供前端按钮置灰与去重）+ 前台文案。 */
    private Mono<ServerResponse> state(ServerRequest request) {
        String ip = ClientIpUtils.of(request);
        if (!rateAllowed("state:" + ip, 120)) {
            return failClosedState();
        }
        return identityOf(request).flatMap(identity -> Mono.zip(
                setting.get(), setting.copy(), drawStore.drawnToday(identity), drawStore.usedToday(identity)))
            .flatMap(tuple -> {
                var cfg = tuple.getT1();
                var copy = tuple.getT2();
                var drawn = tuple.getT3();
                int used = tuple.getT4();
                var body = new LinkedHashMap<String, Object>();
                body.put("dailyDrawLimit", cfg.getDailyDrawLimit());
                body.put("allowDuplicates", cfg.isAllowDuplicates());
                body.put("allowResetArchive", cfg.isAllowResetArchive());
                body.put("quotaExhaustedMessage", cfg.getQuotaExhaustedMessage());
                body.put("usedToday", used);
                body.put("drawnIds", drawn);
                body.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                    : Math.max(0, cfg.getDailyDrawLimit() - used));
                var copyBody = new LinkedHashMap<String, Object>();
                copyBody.put("tearHint", copy.getTearHint());
                copyBody.put("hintEnter", copy.getHintEnter());
                copyBody.put("hintZoom", copy.getHintZoom());
                copyBody.put("btnFlip", copy.getBtnFlip());
                copyBody.put("btnCollect", copy.getBtnCollect());
                copyBody.put("btnBack", copy.getBtnBack());
                copyBody.put("bannerKicker", copy.getBannerKicker());
                copyBody.put("bannerTitle", copy.getBannerTitle());
                copyBody.put("packTag", copy.getPackTag());
                body.put("copy", copyBody);
                return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
            })
            .onErrorResume(e -> failClosedState());
    }

    private Mono<ServerResponse> failClosedState() {
        return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("error", "抽卡规则加载失败，请稍后重试", "degraded", true));
    }

    /* ---------------- 写操作（供 CardFlipPublicEndpoint 以 POST /apis/... 调用） ---------------- */

    /**
     * POST 记录一次抽卡（经 {@code /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/records}）。
     * body: {@code {"cardId":"<卡池内 id>","nonce":"<本次抽卡幂等键>"}}。
     * 身份、额度、卡池成员、重复卡与持久化 nonce 均由服务端校验；不信任客户端 device。
     */
    Mono<ServerResponse> record(ServerRequest request) {
        var ip = ClientIpUtils.of(request);
        return identityOf(request).flatMap(identity -> request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var cardId = body.get("cardId") == null ? "" : body.get("cardId").toString().trim();
                var nonce = body.get("nonce") == null ? "" : body.get("nonce").toString().trim();
                if (!rateAllowed("record:" + ip, 20)) {
                    return jsonResponse(reject("rate_limited", "操作过于频繁，请稍后再试"));
                }
                if (cardId.isEmpty()) {
                    return jsonResponse(reject("invalid_card", "卡片不存在"));
                }
                // 无幂等键的重试会重复计数，统一拒绝（HALO-119）
                if (nonce.isEmpty() || nonce.length() > 128) {
                    return jsonResponse(reject("missing_nonce", "请求缺少有效幂等键，请刷新后重试"));
                }
                return Mono.zip(setting.get(), publicCardIds())
                    .flatMap(tuple -> {
                        var cfg = tuple.getT1();
                        var validIds = tuple.getT2();
                        if (!validIds.contains(cardId)) {
                            return jsonResponse(reject("invalid_card", "卡片不存在"));
                        }
                        return drawStore.recordDraw(identity, cardId, nonce,
                                cfg.getDailyDrawLimit(), cfg.isAllowDuplicates())
                            .flatMap(result -> {
                                var resp = new LinkedHashMap<String, Object>();
                                resp.put("usedToday", result.usedToday());
                                resp.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                                    : Math.max(0, cfg.getDailyDrawLimit() - result.usedToday()));
                                resp.put("allowDuplicates", cfg.isAllowDuplicates());
                                if (result.duplicateRequest()) {
                                    resp.put("ok", false);
                                    resp.put("reason", "duplicate_request");
                                    resp.put("message", "重复请求，请重新抽卡");
                                    return jsonResponse(resp);
                                }
                                if (result.quotaExhausted()) {
                                    resp.put("ok", false);
                                    resp.put("reason", "quota_exhausted");
                                    resp.put("message", cfg.getQuotaExhaustedMessage());
                                    return jsonResponse(resp);
                                }
                                if (result.duplicate()) {
                                    resp.put("ok", false);
                                    resp.put("reason", "duplicate_card");
                                    resp.put("message", "这张卡已收录，请重新抽卡");
                                    return jsonResponse(resp);
                                }
                                resp.put("ok", true);
                                return statsStore.incrementTotal(drawStore.todayDrawTotal().map(Integer::longValue))
                                    .map(total -> {
                                        resp.put("totalDrawCount", total >= 0 ? total : null);
                                        resp.put("statsDegraded", total < 0);
                                        return resp;
                                    })
                                    .onErrorResume(e -> {
                                        LoggerFactory.getLogger(CardFlipRouter.class)
                                            .warn("累计抽卡计数累加失败，降级返回当前值: {}", e.toString());
                                        return statsStore.get().map(s -> {
                                            resp.put("totalDrawCount", s.isUnknown() ? null : s.totalDrawCount());
                                            resp.put("statsDegraded", true);
                                            return resp;
                                        });
                                    })
                                    .flatMap(this::jsonResponse);
                            });
                    })
                    .onErrorResume(e -> {
                        LoggerFactory.getLogger(CardFlipRouter.class)
                            .warn("卡池不可用，拒绝抽卡上报: {}", e.toString());
                        return jsonResponse(reject("cards_unavailable", "卡池暂不可用，请稍后再试"));
                    });
            }));
    }

    /**
     * POST 按邮箱查本人卡（经 {@code /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/my-card}）。
     * 邮箱与回执凭证走请求体，不进访问日志；按 IP、邮箱双重限流，且必须提供发回执时同源发放的
     * 随机 receiptCode（服务端仅保存其 SHA-256 哈希）证明邮箱所有权；本人卡免同意/SENT 过滤，
     * 响应不暴露报名实体 UUID（HALO-122 / HALO-322）。
     */
    Mono<ServerResponse> myCard(ServerRequest request) {
        var ip = ClientIpUtils.of(request);
        if (!rateAllowed("my-card:" + ip, 5)) {
            return jsonResponse(Map.of("found", false, "error", "rate_limited"));
        }
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var raw = body.get("email");
                var email = raw == null ? "" : raw.toString().trim();
                var codeRaw = body.get("receiptCode");
                var receiptCode = codeRaw == null ? "" : codeRaw.toString().trim();
                if (email.isEmpty() || email.length() > 254 || !email.contains("@")
                    || receiptCode.isEmpty() || receiptCode.length() > 64) {
                    return jsonResponse(Map.of("found", false));
                }
                if (!rateAllowed("my-card-mail:" + shortHash(email.toLowerCase(Locale.ROOT)), 5)) {
                    return jsonResponse(Map.of("found", false, "error", "rate_limited"));
                }
                // 按 spec.email 索引精确查询，不触发全量 Signup 扫描
                var options = ListOptions.builder()
                    .andQuery(equal("spec.email", email.toLowerCase(Locale.ROOT)))
                    .build();
                return client.listAll(SignupView.class, options, Sort.unsorted())
                    .collectList()
                    .defaultIfEmpty(List.of())
                    .flatMap(found -> Flux.fromIterable(found)
                        .concatMap(signup -> {
                            var spec = signup.getSpec();
                            if (spec == null || spec.getEmail() == null
                                || !email.equalsIgnoreCase(spec.getEmail().trim())) {
                                return Mono.empty();
                            }
                            return hasValidReceiptCode(signup, receiptCode)
                                .filter(Boolean::booleanValue)
                                .map(ignored -> buildOwnCard(signup));
                        })
                        .next()
                        .map(card -> {
                            Map<String, Object> resp = new LinkedHashMap<>();
                            resp.put("found", true);
                            resp.put("card", card);
                            return resp;
                        })
                        .defaultIfEmpty(Map.<String, Object>of("found", false)))
                    .flatMap(this::jsonResponse)
                    .onErrorResume(e -> jsonResponse(Map.of("found", false)));
            });
    }

    /** 生成随机回执凭证并把 SHA-256 哈希落盘；明文仅返回一次，供回执邮件/网页小票同源发放。 */
    public Mono<String> issueReceiptCode(String signupName, String email) {
        String code = randomReceiptCode();
        return upsertReceiptHash(receiptKeyOf(signupName, email), sha256Hex(code), 0)
            .thenReturn(code);
    }

    static String randomReceiptCode() {
        byte[] bytes = new byte[RECEIPT_CODE_LEN];
        RECEIPT_RANDOM.nextBytes(bytes);
        var out = new StringBuilder(RECEIPT_CODE_LEN);
        for (byte b : bytes) {
            out.append(RECEIPT_ALPHABET.charAt((b & 0xff) % RECEIPT_ALPHABET.length()));
        }
        return out.toString();
    }

    static String sha256Hex(String input) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 不可用", e);
        }
    }

    private static String receiptKeyOf(String signupName, String email) {
        return shortHash((signupName == null ? "" : signupName) + "|"
            + (email == null ? "" : email.trim().toLowerCase(Locale.ROOT)));
    }

    private Mono<ConfigMap> upsertReceiptHash(String key, String hash, int attempt) {
        var fetch = client.fetch(ConfigMap.class, RECEIPT_CODE_CM);
        Mono<ConfigMap> existing = fetch == null ? Mono.empty() : fetch;
        return existing.defaultIfEmpty(receiptCodeCm())
            .flatMap(cm -> {
                Map<String, String> data = cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
                data.put(key, hash);
                cm.setData(data);
                boolean isNew = cm.getMetadata() == null || cm.getMetadata().getName() == null
                    || cm.getMetadata().getVersion() == null;
                if (isNew) {
                    cm.setMetadata(receiptCodeMetadata());
                }
                return isNew ? client.create(cm) : client.update(cm);
            })
            .onErrorResume(e -> CardFlipStatsStore.isOptimisticConflict(e) && attempt < 5
                ? upsertReceiptHash(key, hash, attempt + 1) : Mono.error(e));
    }

    private static ConfigMap receiptCodeCm() {
        var cm = new ConfigMap();
        cm.setMetadata(receiptCodeMetadata());
        cm.setData(new HashMap<>());
        return cm;
    }

    private static Metadata receiptCodeMetadata() {
        var meta = new Metadata();
        meta.setName(RECEIPT_CODE_CM);
        return meta;
    }

    /** 优先取 Signup 注解中的凭证哈希，其次取本插件 ConfigMap；无存储哈希一律拒绝。 */
    private Mono<String> storedReceiptHash(SignupView signup) {
        var meta = signup.getMetadata();
        if (meta == null) {
            return Mono.empty();
        }
        String annotated = meta.getAnnotations() == null
            ? null : meta.getAnnotations().get(RECEIPT_HASH_ANNOTATION);
        if (annotated != null && !annotated.isBlank()) {
            return Mono.just(annotated.trim().toLowerCase(Locale.ROOT));
        }
        var spec = signup.getSpec();
        String email = spec == null || spec.getEmail() == null ? "" : spec.getEmail();
        String key = receiptKeyOf(meta.getName(), email);
        var fetch = client.fetch(ConfigMap.class, RECEIPT_CODE_CM);
        if (fetch == null) {
            return Mono.empty();
        }
        return fetch.map(cm -> cm.getData() == null ? null : cm.getData().get(key))
            .map(v -> v == null || v.isBlank() ? "" : v.trim().toLowerCase(Locale.ROOT))
            .filter(v -> !v.isEmpty());
    }

    private Mono<Boolean> hasValidReceiptCode(SignupView signup, String candidate) {
        if (candidate == null || candidate.isBlank()) {
            return Mono.just(false);
        }
        return storedReceiptHash(signup)
            .map(expected -> expected.length() == 64 && MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                sha256Hex(candidate).getBytes(StandardCharsets.UTF_8)))
            .defaultIfEmpty(false);
    }

    /** 本人卡不受公开卡池的 SENT 与 exchangeSelected 过滤影响，但仍不输出报名 UUID。 */
    private Map<String, Object> buildOwnCard(SignupView signup) {
        var spec = signup.getSpec();
        String entityName = signup.getMetadata() == null || signup.getMetadata().getName() == null
            ? "" : signup.getMetadata().getName();
        var row = new LinkedHashMap<String, Object>();
        row.put("id", "gn-exchange-" + shortHash(entityName));
        row.put("kind", "exchange");
        row.put("night", 1);
        row.put("no", 1);
        row.put("title", "");
        row.put("body", spec.getWish() == null ? "" : spec.getWish().trim());
        row.put("signer", spec.getNickname() == null || spec.getNickname().isBlank()
            ? "匿名同学" : spec.getNickname().trim());
        row.put("wall", spec.getWall() == null ? "" : spec.getWall().trim());
        row.put("school", spec.getSchool() == null ? "" : spec.getSchool().trim());
        row.put("rarity", "common");
        return row;
    }

    private Map<String, Object> reject(String reason, String message) {
        var body = new LinkedHashMap<String, Object>();
        body.put("ok", false);
        body.put("reason", reason);
        body.put("message", message);
        return body;
    }

    private Mono<ServerResponse> jsonResponse(Map<String, Object> body) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
    }

    private boolean rateAllowed(String key, int limit) {
        return rateAllowed(key, limit, System.currentTimeMillis());
    }

    /** 可注入时间的限流入口，供单测验证窗口滑动重置（HALO-326）。 */
    boolean rateAllowed(String key, int limit, long now) {
        purgeExpiredRateWindows(now);
        return rateWindows.computeIfAbsent(key, ignored -> new RateWindow(now)).tryAcquire(limit, now);
    }

    private void purgeExpiredRateWindows(long now) {
        if (rateWindows.size() > 1024) {
            rateWindows.entrySet().removeIf(e -> e.getValue().isExpired(now));
        }
    }

    /** 来信计数短时缓存（15 秒），与卡池缓存共用失效钩子，避免每次 cards 都 countBy。 */
    private Mono<Long> letterCount() {
        var cached = letterCountCache;
        if (cached != null && cached.isValid()) {
            return Mono.just(cached.count());
        }
        // letter 正文不进卡池，只取计数，避免全量加载来信内容。
        return client.countBy(GoodnightLetterView.class, ListOptions.builder().build())
            .defaultIfEmpty(0L)
            .doOnNext(count -> letterCountCache = new LetterCountCache(
                count, System.currentTimeMillis() + SIGNUP_CACHE_TTL.toMillis()));
    }

    /** 报名卡池短时缓存（15 秒），cards / state / record / my-card 共用，避免重复全量查询。 */
    private Mono<List<SignupView>> signups() {
        var cached = signupCache;
        if (cached != null && cached.isValid()) {
            return Mono.just(cached.signups());
        }
        return client.listAll(SignupView.class, ListOptions.builder().build(), Sort.unsorted())
            .collectList()
            .defaultIfEmpty(List.of())
            .doOnNext(list -> signupCache = new SignupCache(list,
                System.currentTimeMillis() + SIGNUP_CACHE_TTL.toMillis()));
    }

    private Mono<List<String>> publicCardIds() {
        return signups().map(signups -> {
            var ids = new ArrayList<String>();
            for (var row : buildExchangeCards(signups)) {
                ids.add(String.valueOf(row.get("id")));
            }
            return ids;
        });
    }

    /**
     * 抽卡身份：已登录用户按账号摘要（不绑 IP，避免 NAT 误伤与换 IP 刷额度），
     * 匿名访客按服务端可信 IP 摘要（XFF 仅在可信反代下生效，见 ClientIpUtils）。
     * state 与 record 两条链路共用，保证扣减与显示一致。
     */
    private Mono<String> identityOf(ServerRequest request) {
        String ip = ClientIpUtils.of(request);
        return request.principal()
            .map(principal -> identityOf(ip, principal.getName()))
            .defaultIfEmpty(identityOf(ip, null))
            .onErrorReturn(identityOf(ip, null));
    }

    static String identityOf(String ip, String principalName) {
        String ipIdentity = "ip-" + shortHash(ip == null ? "unknown" : ip);
        if (principalName == null || principalName.isBlank()
            || "anonymousUser".equals(principalName)
            || "anonymous".equalsIgnoreCase(principalName)) {
            return ipIdentity;
        }
        return "acct-" + shortHash(principalName);
    }

    private static String shortHash(String input) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(input.getBytes(StandardCharsets.UTF_8));
            var hex = new StringBuilder(32);
            for (int i = 0; i < 16; i++) {
                hex.append(String.format(Locale.ROOT, "%02x", digest[i] & 0xff));
            }
            return hex.toString();
        } catch (Exception e) {
            return "fallback-" + Integer.toHexString(input.hashCode());
        }
    }

    private Map<String, Object> assemble(long letterCount, List<SignupView> signups) {
        var cards = buildExchangeCards(signups);
        var body = new LinkedHashMap<String, Object>();
        body.put("source", "PluginGoodnight (read-only)");
        body.put("letterTasks", letterCount);
        body.put("signups", signups.size());
        body.put("count", cards.size());
        body.put("cards", cards);
        return body;
    }

    /**
     * 把交换晚安报名组装成卡片行：只收录已确认公开（SENT）且报名时明示同意交换（exchangeSelected=true）的记录，
     * 未同意与存量 null 一律排除，绝不按默认同意公开寄语全文/昵称/学校；
     * 按 creationTimestamp / metadata.name 稳定排序，卡 id 由报名实体名 SHA-256 派生；
     * 绝不输出报名实体 UUID（code/source）。
     */
    private List<Map<String, Object>> buildExchangeCards(List<SignupView> signups) {
        var sorted = new ArrayList<>(signups);
        sorted.sort(Comparator
            .comparing((SignupView s) -> s.getMetadata() == null ? null : s.getMetadata().getCreationTimestamp(),
                Comparator.nullsLast(Comparator.naturalOrder()))
            .thenComparing(s -> s.getMetadata() == null || s.getMetadata().getName() == null
                ? "" : s.getMetadata().getName()));
        var cards = new ArrayList<Map<String, Object>>();
        for (var signup : sorted) {
            var spec = signup.getSpec();
            if (spec == null || spec.getWish() == null || spec.getWish().isBlank()) {
                continue;
            }
            var status = spec.getStatus() == null ? "" : spec.getStatus().trim().toUpperCase(Locale.ROOT);
            if (!"SENT".equals(status)) {
                continue;
            }
            // 仅明示同意交换（exchangeSelected=true）的寄语进入公开卡池；存量 null 按未同意处理
            if (!Boolean.TRUE.equals(spec.getExchangeSelected())) {
                continue;
            }
            String entityName = signup.getMetadata() == null || signup.getMetadata().getName() == null
                ? "" : signup.getMetadata().getName();
            var row = new LinkedHashMap<String, Object>();
            row.put("id", "gn-exchange-" + shortHash(entityName));
            row.put("kind", "exchange");
            row.put("night", 1);
            row.put("no", cards.size() + 1);
            row.put("title", "");
            row.put("body", spec.getWish().trim());
            row.put("signer", spec.getNickname() == null || spec.getNickname().isBlank()
                ? "匿名同学" : spec.getNickname().trim());
            row.put("wall", spec.getWall() == null ? "" : spec.getWall().trim());
            row.put("school", spec.getSchool() == null ? "" : spec.getSchool().trim());
            row.put("rarity", "common");
            cards.add(row);
        }
        return cards;
    }

    /* ---------------- 资源读取（插件 classloader） ---------------- */

    private static byte[] readBytes(String classpathLocation) throws java.io.IOException {
        var loader = CardFlipRouter.class.getClassLoader();
        try (var in = loader.getResourceAsStream(classpathLocation)) {
            if (in == null) {
                throw new java.io.FileNotFoundException(classpathLocation);
            }
            return in.readAllBytes();
        }
    }

    private static String readText(String classpathLocation) throws java.io.IOException {
        try (var in = new java.io.ByteArrayInputStream(readBytes(classpathLocation))) {
            var html = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            if (html.contains("<head>") && !html.contains(BASE_TAG)) {
                html = html.replace("<head>", "<head>\n  " + BASE_TAG);
            }
            return html;
        }
    }

    private static MediaType mediaTypeOf(String filename) {
        var dot = filename.lastIndexOf('.');
        if (dot < 0) {
            return MediaType.APPLICATION_OCTET_STREAM;
        }
        var ext = filename.substring(dot + 1).toLowerCase(Locale.ROOT);
        return MEDIA_TYPES.getOrDefault(ext, MediaType.APPLICATION_OCTET_STREAM);
    }

    /* ---------------- 只读视图（与 PluginGoodnight 同 GVK，仅用于读取） ---------------- */

    @GVK(group = "goodnight.plugin.halo.run", version = "v1alpha1", kind = "GoodnightLetter",
        plural = "goodnightletters", singular = "goodnightletter")
    public static class GoodnightLetterView extends AbstractExtension {

        private Spec spec;

        public Spec getSpec() {
            return spec;
        }

        public void setSpec(Spec spec) {
            this.spec = spec;
        }

        public static class Spec {
            private String title;
            private String mailSubject;
            private String mailBody;
            private List<Letter> letters;

            public String getTitle() {
                return title;
            }

            public void setTitle(String title) {
                this.title = title;
            }

            public String getMailSubject() {
                return mailSubject;
            }

            public void setMailSubject(String mailSubject) {
                this.mailSubject = mailSubject;
            }

            public String getMailBody() {
                return mailBody;
            }

            public void setMailBody(String mailBody) {
                this.mailBody = mailBody;
            }

            public List<Letter> getLetters() {
                return letters;
            }

            public void setLetters(List<Letter> letters) {
                this.letters = letters;
            }
        }

        public static class Letter {
            private String title;
            private String subject;
            private String body;

            public String getTitle() {
                return title;
            }

            public void setTitle(String title) {
                this.title = title;
            }

            public String getSubject() {
                return subject;
            }

            public void setSubject(String subject) {
                this.subject = subject;
            }

            public String getBody() {
                return body;
            }

            public void setBody(String body) {
                this.body = body;
            }
        }
    }

    @GVK(group = "goodnight.plugin.halo.run", version = "v1alpha1", kind = "Signup",
        plural = "signups", singular = "signup")
    public static class SignupView extends AbstractExtension {

        private Spec spec;

        public Spec getSpec() {
            return spec;
        }

        public void setSpec(Spec spec) {
            this.spec = spec;
        }

        public static class Spec {
            private String email;
            private String nickname;
            private String school;
            private String wall;
            private String wish;
            private String status;
            private Boolean exchangeSelected;
            private String sentAt;

            public String getEmail() {
                return email;
            }

            public void setEmail(String email) {
                this.email = email;
            }

            public String getNickname() {
                return nickname;
            }

            public void setNickname(String nickname) {
                this.nickname = nickname;
            }

            public String getSchool() {
                return school;
            }

            public void setSchool(String school) {
                this.school = school;
            }

            public String getWall() {
                return wall;
            }

            public void setWall(String wall) {
                this.wall = wall;
            }

            public String getWish() {
                return wish;
            }

            public void setWish(String wish) {
                this.wish = wish;
            }

            public String getStatus() {
                return status;
            }

            public void setStatus(String status) {
                this.status = status;
            }

            public Boolean getExchangeSelected() {
                return exchangeSelected;
            }

            public void setExchangeSelected(Boolean exchangeSelected) {
                this.exchangeSelected = exchangeSelected;
            }

            public String getSentAt() {
                return sentAt;
            }

            public void setSentAt(String sentAt) {
                this.sentAt = sentAt;
            }
        }
    }
}
