package run.halo.cardflip;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import run.halo.app.extension.AbstractExtension;
import run.halo.app.extension.GVK;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.ReactiveExtensionClient;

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
 * 避免 GET 副作用与 Spring Security CSRF 拦截；额度身份由服务端 IP 归一，不接受客户端自报 device。</p>
 */
@Component
public class CardFlipRouter implements RouterFunction<ServerResponse> {

    private static final String PREFIX = "/cardflip";
    private static final String BASE_DIR = "static/cardflip/";
    private static final String BASE_TAG = "<base href=\"/cardflip/\">";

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

    /** 简单固定窗口限流：记录与查本人卡各一个桶，防脚本高频刷取。 */
    private final Map<String, RateWindow> rateWindows = new ConcurrentHashMap<>();
    /** 幂等键去重：已受理的 nonce 5 分钟内不重复记账。 */
    private final Map<String, Long> seenNonces = new ConcurrentHashMap<>();
    private static final long NONCE_TTL_MS = 5L * 60L * 1000L;

    private static final class RateWindow {
        private final long start = System.currentTimeMillis();
        private int count;

        synchronized boolean tryAcquire(int limit) {
            if (System.currentTimeMillis() - start >= 60_000L) {
                count = 0;
            }
            if (count >= limit) {
                return false;
            }
            count++;
            return true;
        }
    }

    private final ReactiveExtensionClient client;
    private final CardFlipSetting setting;
    private final CardFlipDrawStore drawStore;
    private final CardFlipStatsStore statsStore;

    private final RouterFunction<ServerResponse> delegate;

    public CardFlipRouter(ReactiveExtensionClient client, CardFlipSetting setting, CardFlipDrawStore drawStore,
                          CardFlipStatsStore statsStore) {
        LoggerFactory.getLogger(CardFlipRouter.class).info("CardFlipRouter bean created");
        this.client = client;
        this.setting = setting;
        this.drawStore = drawStore;
        this.statsStore = statsStore;
        this.delegate = RouterFunctions.route()
            .GET(PREFIX + "/api/cards", this::cards)
            .GET(PREFIX + "/api/state", this::state)
            .GET(PREFIX + "/**", this::asset)
            .build();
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
        if (relative.isEmpty() || "index.html".equals(relative)) {
            return ServerResponse.notFound().build();
        }
        if (relative.contains("..") || relative.contains("\\")) {
            return ServerResponse.notFound().build();
        }
        final var rel = relative;
        final var mediaType = mediaTypeOf(rel);
        return Mono.fromCallable(() -> {
                if (MediaType.TEXT_HTML.equals(mediaType)) {
                    return readText(BASE_DIR + rel).getBytes(StandardCharsets.UTF_8);
                }
                return readBytes(BASE_DIR + rel);
            })
            .flatMap(bytes -> ServerResponse.ok()
                .contentType(mediaType)
                .cacheControl(CacheControl.noCache())
                .bodyValue(bytes))
            .onErrorResume(e -> ServerResponse.notFound().build());
    }

    /* ---------------- 只读数据接口 ---------------- */

    private Mono<ServerResponse> cards(ServerRequest request) {
        var letterMono = client.listAll(GoodnightLetterView.class, ListOptions.builder().build(), Sort.unsorted())
            .collectList()
            .defaultIfEmpty(List.of());
        var signupMono = client.listAll(SignupView.class, ListOptions.builder().build(), Sort.unsorted())
            .collectList()
            .defaultIfEmpty(List.of());

        return Mono.zip(letterMono, signupMono).map(tuple -> assemble(tuple.getT1(), tuple.getT2()))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(e -> ServerResponse.status(500)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("error", "加载失败，请稍后重试", "cards", List.of())));
    }

    /** 返回抽卡规则 + 当天已用次数 + 已抽卡片 id（供前端按钮置灰与去重）+ 前台文案。 */
    private Mono<ServerResponse> state(ServerRequest request) {
        var identity = identityOf(request);
        return Mono.zip(setting.get(), setting.copy(), drawStore.drawnToday(identity))
            .flatMap(tuple -> {
                var cfg = tuple.getT1();
                var copy = tuple.getT2();
                var drawn = tuple.getT3();
                var body = new LinkedHashMap<String, Object>();
                body.put("dailyDrawLimit", cfg.getDailyDrawLimit());
                body.put("allowDuplicates", cfg.isAllowDuplicates());
                body.put("allowResetArchive", cfg.isAllowResetArchive());
                body.put("quotaExhaustedMessage", cfg.getQuotaExhaustedMessage());
                body.put("usedToday", drawn.size());
                body.put("drawnIds", drawn);
                body.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                    : Math.max(0, cfg.getDailyDrawLimit() - drawn.size()));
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
            .onErrorResume(e -> ServerResponse.status(500)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("error", "加载失败，请稍后重试")));
    }

    /* ---------------- 写操作（供 CardFlipPublicEndpoint 以 POST /apis/... 调用） ---------------- */

    /**
     * POST 记录一次抽卡（经 {@code /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/records}）。
     * body: {@code {"cardId":"<卡池内 id>","nonce":"<本次抽卡幂等键>"}}。
     * 身份、额度、卡池成员、重复卡均由服务端校验；不信任客户端 device。
     */
    Mono<ServerResponse> record(ServerRequest request) {
        var ip = ClientIpUtils.of(request);
        var identity = identityOf(request);
        return request.bodyToMono(Map.class)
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
                if (!nonce.isEmpty()) {
                    purgeExpiredNonces();
                    if (seenNonces.putIfAbsent(nonce + "|" + identity, System.currentTimeMillis()) != null) {
                        return jsonResponse(reject("duplicate_request", "重复请求，请重新抽卡"));
                    }
                }
                return Mono.zip(setting.get(), publicCardIds())
                    .flatMap(tuple -> {
                        var cfg = tuple.getT1();
                        var validIds = tuple.getT2();
                        if (!validIds.contains(cardId)) {
                            return jsonResponse(reject("invalid_card", "卡片不存在"));
                        }
                        return drawStore.recordDraw(identity, cardId,
                                cfg.getDailyDrawLimit(), cfg.isAllowDuplicates())
                            .flatMap(result -> {
                                var resp = new LinkedHashMap<String, Object>();
                                resp.put("usedToday", result.drawn().size());
                                resp.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                                    : Math.max(0, cfg.getDailyDrawLimit() - result.drawn().size()));
                                resp.put("allowDuplicates", cfg.isAllowDuplicates());
                                if (result.quotaExhausted()) {
                                    resp.put("ok", false);
                                    resp.put("reason", "quota_exhausted");
                                    resp.put("message", cfg.getQuotaExhaustedMessage());
                                    if (!nonce.isEmpty()) {
                                        seenNonces.remove(nonce + "|" + identity);
                                    }
                                    return jsonResponse(resp);
                                }
                                if (result.duplicate()) {
                                    resp.put("ok", false);
                                    resp.put("reason", "duplicate_card");
                                    resp.put("message", "这张卡已收录，请重新抽卡");
                                    if (!nonce.isEmpty()) {
                                        seenNonces.remove(nonce + "|" + identity);
                                    }
                                    return jsonResponse(resp);
                                }
                                resp.put("ok", true);
                                return statsStore.incrementTotal(drawStore.todayDrawTotal().map(Integer::longValue))
                                    .map(total -> {
                                        resp.put("totalDrawCount", total);
                                        return resp;
                                    })
                                    .onErrorResume(e -> {
                                        LoggerFactory.getLogger(CardFlipRouter.class)
                                            .warn("累计抽卡计数累加失败，降级返回当前值: {}", e.toString());
                                        return statsStore.get().map(s -> {
                                            resp.put("totalDrawCount", s.totalDrawCount());
                                            return resp;
                                        });
                                    })
                                    .flatMap(this::jsonResponse);
                            });
                    });
            });
    }

    /**
     * POST 按邮箱查本人卡（经 {@code /apis/api.plugin.halo.run/v1alpha1/plugins/PluginCardFlip/my-card}）。
     * 邮箱走请求体，不进访问日志；按 IP 限流；响应不暴露报名实体 UUID。
     */
    Mono<ServerResponse> myCard(ServerRequest request) {
        var ip = ClientIpUtils.of(request);
        if (!rateAllowed("my-card:" + ip, 10)) {
            return jsonResponse(Map.of("found", false, "error", "rate_limited"));
        }
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var raw = body.get("email");
                var email = raw == null ? "" : raw.toString().trim();
                if (email.isEmpty() || email.length() > 254 || !email.contains("@")) {
                    return jsonResponse(Map.of("found", false));
                }
                return client.listAll(SignupView.class, ListOptions.builder().build(), Sort.unsorted())
                    .collectList()
                    .defaultIfEmpty(List.of())
                    .flatMap(signups -> {
                        var rows = buildExchangeCards(signups, true);
                        Map<String, Object> matched = null;
                        for (var signup : signups) {
                            var spec = signup.getSpec();
                            if (spec == null || spec.getEmail() == null
                                || !email.equalsIgnoreCase(spec.getEmail().trim())) {
                                continue;
                            }
                            var name = signup.getMetadata().getName() == null ? "" : signup.getMetadata().getName();
                            for (var row : rows) {
                                if (name.equals(row.get("code"))) {
                                    matched = new LinkedHashMap<>(row);
                                    matched.remove("code");
                                    matched.remove("source");
                                    break;
                                }
                            }
                            if (matched != null) {
                                break;
                            }
                        }
                        var resp = new LinkedHashMap<String, Object>();
                        resp.put("found", matched != null);
                        if (matched != null) {
                            resp.put("card", matched);
                        }
                        return jsonResponse(resp);
                    })
                    .onErrorResume(e -> jsonResponse(Map.of("found", false)));
            });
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
        return rateWindows.computeIfAbsent(key, ignored -> new RateWindow()).tryAcquire(limit);
    }

    private void purgeExpiredNonces() {
        long now = System.currentTimeMillis();
        if (seenNonces.size() > 2048) {
            seenNonces.entrySet().removeIf(e -> now - e.getValue() > NONCE_TTL_MS);
        }
    }

    private Mono<List<String>> publicCardIds() {
        return client.listAll(SignupView.class, ListOptions.builder().build(), Sort.unsorted())
            .collectList()
            .defaultIfEmpty(List.of())
            .map(signups -> {
                var ids = new ArrayList<String>();
                for (var row : buildExchangeCards(signups, false)) {
                    ids.add(String.valueOf(row.get("id")));
                }
                return ids;
            });
    }

    /**
     * 抽卡身份：只取服务端可信客户端 IP 并做摘要，杜绝客户端自报 device 重置每日额度。
     * state 与 record 两条链路共用，保证扣减与显示一致。
     */
    private String identityOf(ServerRequest request) {
        String ip = ClientIpUtils.of(request);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(ip.getBytes(StandardCharsets.UTF_8));
            var hex = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                hex.append(String.format(Locale.ROOT, "%02x", digest[i] & 0xff));
            }
            return "ip-" + hex;
        } catch (Exception e) {
            return "ip-fallback";
        }
    }

    private Map<String, Object> assemble(List<GoodnightLetterView> letters, List<SignupView> signups) {
        var cards = buildExchangeCards(signups, false);
        var body = new LinkedHashMap<String, Object>();
        body.put("source", "PluginGoodnight (read-only)");
        body.put("letterTasks", letters.size());
        body.put("signups", signups.size());
        body.put("count", cards.size());
        body.put("cards", cards);
        return body;
    }

    /**
     * 把交换晚安报名组装成卡片行：只收录已确认公开（SENT）的报名，
     * 默认不输出报名实体 UUID（code/source）；仅 myCard 内部匹配时可临时开启。
     */
    private List<Map<String, Object>> buildExchangeCards(List<SignupView> signups, boolean includeInternalCode) {
        var cards = new ArrayList<Map<String, Object>>();
        var exchangeSeq = new int[] {0, 0};
        for (var signup : signups) {
            var spec = signup.getSpec();
            if (spec == null || spec.getWish() == null || spec.getWish().isBlank()) {
                continue;
            }
            var status = spec.getStatus() == null ? "" : spec.getStatus().trim().toUpperCase(Locale.ROOT);
            if (!"SENT".equals(status)) {
                continue;
            }
            var idx = exchangeSeq[0] + exchangeSeq[1];
            var night = idx % 2 == 0 ? 1 : 2;
            exchangeSeq[night - 1] += 1;
            var no = exchangeSeq[night - 1];
            var row = new LinkedHashMap<String, Object>();
            row.put("id", "gn-exchange-%s-%d".formatted(night == 1 ? "n1" : "n2", no));
            row.put("kind", "exchange");
            row.put("night", night);
            row.put("no", no);
            row.put("title", "");
            row.put("body", spec.getWish().trim());
            row.put("signer", spec.getNickname() == null || spec.getNickname().isBlank()
                ? "匿名同学" : spec.getNickname().trim());
            row.put("wall", spec.getWall() == null ? "" : spec.getWall().trim());
            row.put("school", spec.getSchool() == null ? "" : spec.getSchool().trim());
            row.put("rarity", "common");
            if (includeInternalCode && signup.getMetadata() != null) {
                row.put("code", signup.getMetadata().getName() == null ? "" : signup.getMetadata().getName());
            }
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

            public String getSentAt() {
                return sentAt;
            }

            public void setSentAt(String sentAt) {
                this.sentAt = sentAt;
            }
        }
    }
}
