package run.halo.cardflip;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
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
 * 抽卡翻信页 + 只读数据接口。
 *
 * <ul>
 *   <li>GET /cardflip              → 抽卡翻信首页：后台配了「抽卡翻信页地址」则 302 跳转到该单页
 *                                  （页面由主题模板 page_cardflip.html 渲染）；未配置则直接显示插件自带页面</li>
 *   <li>GET /cardflip/**           → 页面静态资源（src/*.js、src/styles.css、assets/**）</li>
 *   <li>GET /cardflip/api/cards    → 从 PluginGoodnight 只读拉取晚安信 / 交换晚安，组装成卡池 JSON</li>
 * </ul>
 *
 * <p>数据来源：PluginGoodnight（group {@code goodnight.plugin.halo.run}）的
 * {@code GoodnightLetter}（定时晚安信，含多封分发 letters）与 {@code Signup}（报名，wish 即交换晚安）。
 * 本插件只调用 {@link ReactiveExtensionClient} 的查询方法，不写、不更新、不删除任何 goodnight 数据。</p>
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
        Map.entry("ico", MediaType.valueOf("image/x-icon"))
    );

    private final ReactiveExtensionClient client;
    private final CardFlipSetting setting;
    private final CardFlipDrawStore drawStore;
    private final CardFlipStatsStore statsStore;

    private final RouterFunction<ServerResponse> delegate;

    public CardFlipRouter(ReactiveExtensionClient client, CardFlipSetting setting, CardFlipDrawStore drawStore,
                          CardFlipStatsStore statsStore) {
        org.slf4j.LoggerFactory.getLogger(CardFlipRouter.class).info("CardFlipRouter bean created");
        this.client = client;
        this.setting = setting;
        this.drawStore = drawStore;
        this.statsStore = statsStore;
        this.delegate = RouterFunctions.route()
            // 前台页不再由插件提供：/cardflip 由主题模板「抽卡翻信」渲染的单页接管
            // （与 PluginGoodnight 同一套做法 —— 插件只提供 API 与静态资源）
            .GET(PREFIX + "/api/cards", this::cards)
            .GET(PREFIX + "/api/my-card", this::myCard)
            .GET(PREFIX + "/api/state", this::state)
            .POST(PREFIX + "/api/record", this::record)
            .GET(PREFIX + "/api/record", this::recordByGet)
            .GET(PREFIX + "/api/settings-raw", this::settingsRaw)
            .GET(PREFIX + "/api/settings-rebuild", this::settingsRebuild)
            .GET(PREFIX + "/**", this::asset)
            .build();
    }

    /**
     * 插件配置 ConfigMap：即 plugin.yaml 的 {@code configMapName}（= plugin-cardflip-configmap）。
     *
     * <p>⚠️ 不是 Setting 资源的名字 plugin-cardflip-settings：后台设置页走
     * {@code GET /apis/api.console.halo.run/v1alpha1/plugins/{name}/json-config}，
     * 读的就是 configMapName 这个 ConfigMap，且要求 data 按<b>分组嵌套</b>：
     * {@code {"basic":"{...该组表单值...}","copy":"{...}"}}（前端 use-plugin → Setting.vue：
     * {@code data[group]} 取不到就直接不渲染表单 ⇒ 设置页整片空白）。</p>
     */
    private static final String SETTINGS_CM = "plugin-cardflip-configmap";

    /**
     * 读取设置 ConfigMap 的原始内容（排查后台「设置页空白」用）。
     * <p>值是 JSON 字符串（如 basic 组本身就是一段 JSON），必须转义，否则返回体不是合法 JSON。</p>
     */
    private Mono<ServerResponse> settingsRaw(ServerRequest request) {
        return client.fetch(run.halo.app.extension.ConfigMap.class, SETTINGS_CM)
            .map(cm -> {
                var data = cm.getData();
                var keys = new java.util.ArrayList<String>();
                var values = new java.util.LinkedHashMap<String, String>();
                if (data != null) {
                    data.forEach((k, v) -> {
                        keys.add(k);
                        values.put(k, v);
                    });
                }
                var body = new java.util.LinkedHashMap<String, Object>();
                body.put("exists", true);
                body.put("configMap", SETTINGS_CM);
                body.put("keys", keys);
                body.put("values", values);
                try {
                    return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(body);
                } catch (Exception e) {
                    return "{\"exists\":false,\"keys\":[],\"values\":{}}";
                }
            })
            .defaultIfEmpty("{\"exists\":false,\"keys\":[],\"values\":{}}")
            .flatMap(body -> ServerResponse.ok().header("Content-Type", "application/json").bodyValue(body));
    }

    /**
     * 重建设置 ConfigMap：按 settings.yaml 的两组（basic / copy）写入分组嵌套的默认值。
     */
    private Mono<ServerResponse> settingsRebuild(ServerRequest request) {
        // data 必须是「分组名 → 该组表单值的 JSON 字符串」：
        //   {"basic":"{\"dailyDrawLimit\":5,...}","copy":"{\"tearHint\":\"...\",...}"}
        // 后台 Setting.vue 取 data[group] 当 FormKit 的 value；取不到 ⇒ 整片空白。
        var basic = new java.util.LinkedHashMap<String, Object>();
        basic.put("dailyDrawLimit", 5);
        basic.put("allowDuplicates", false);
        basic.put("allowResetArchive", true);
        basic.put("quotaExhaustedMessage", "今日抽卡次数已用完，明天再来吧。");
        basic.put("pageUrl", "");
        var copy = new java.util.LinkedHashMap<String, Object>();
        copy.put("tearHint", "撕开今晚的信");
        copy.put("hintEnter", "撕开这包抽 1 封晚安信，翻开后点开可滚动读全文");
        copy.put("hintZoom", "点击卡片可放大");
        copy.put("btnFlip", "翻开这封信");
        copy.put("btnCollect", "收下卡片");
        copy.put("btnBack", "返回陈列");
        copy.put("bannerKicker", "2027晚安计划");
        copy.put("bannerTitle", "点击卡片翻转");
        copy.put("packTag", "晚安计划");
        var fresh = new java.util.HashMap<String, String>();
        try {
            fresh.put("basic", new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(basic));
            fresh.put("copy", new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(copy));
        } catch (Exception e) {
            return ServerResponse.status(500).bodyValue("{\"error\":\"serialize\"}");
        }
        return client.fetch(run.halo.app.extension.ConfigMap.class, SETTINGS_CM)
            .flatMap(cm -> {
                cm.setData(fresh);
                return client.update(cm).then();
            })
            .switchIfEmpty(Mono.defer(() -> {
                var cm = new run.halo.app.extension.ConfigMap();
                cm.setMetadata(new run.halo.app.extension.Metadata());
                cm.getMetadata().setName(SETTINGS_CM);
                cm.setData(fresh);
                return client.create(cm).then();
            }))
            .flatMap(ignored -> ServerResponse.ok()
                .header("Content-Type", "application/json")
                .bodyValue("{\"ok\":true}"))
            .onErrorResume(e -> ServerResponse.status(500)
                .header("Content-Type", "application/json")
                .bodyValue("{\"error\":\"" + String.valueOf(e.getMessage()).replace('"', '\'') + "\"}"));
    }

    @Override
    public Mono<HandlerFunction<ServerResponse>> route(ServerRequest request) {
        org.slf4j.LoggerFactory.getLogger(CardFlipRouter.class).info("CardFlipRouter route: {}", request.path());
        // 前台页 /cardflip 由主题模板「抽卡翻信」渲染的单页接管。
        // 插件路由优先级高于 Halo 内容路由，这里必须「不匹配」精确路径 /cardflip，
        // 请求才会继续往下走到单页路由；返回 404 会被当作已处理，单页永远拿不到请求。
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
            // 前台页由主题模板渲染的单页接管（/cardflip）。
            // 这里返回 404 而不是 302 —— 插件路由优先级高于 Halo 内容路由，
            // 若在此重定向会自己拦下 /cardflip，单页永远拿不到请求。
            return ServerResponse.notFound().build();
        }
        if (relative.contains("..")) {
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
                .bodyValue(Map.of("error", String.valueOf(e.getMessage()), "cards",
                    List.of())));
    }

    /* ---------------- 抽卡状态 / 抽卡接口 ---------------- */

    /** 返回抽卡规则 + 当天已用次数 + 已抽卡片 id（供前端按钮置灰与去重）+ 前台文案。 */
    private Mono<ServerResponse> state(ServerRequest request) {
        var identity = identityOf(request);
        return Mono.zip(setting.get(), setting.copy())
            .flatMap(tuple -> {
                var cfg = tuple.getT1();
                var copy = tuple.getT2();
                return drawStore.drawnToday(identity).map(drawn -> {
                    var body = new LinkedHashMap<String, Object>();
                    body.put("dailyDrawLimit", cfg.getDailyDrawLimit());
                    body.put("allowDuplicates", cfg.isAllowDuplicates());
                    body.put("allowResetArchive", cfg.isAllowResetArchive());
                    body.put("quotaExhaustedMessage", cfg.getQuotaExhaustedMessage());
                    body.put("usedToday", drawn.size());
                    body.put("drawnIds", drawn);
                    body.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                        : Math.max(0, cfg.getDailyDrawLimit() - drawn.size()));
                    // 前台文案（copy 分组）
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
                    return body;
                });
            })
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body));
    }

    /**
     * 记录一次抽卡：前端本地抽卡后上报，服务端按设备/IP 扣减每日额度。
     * 请求体 {@code {"device":"<客户端设备标识>","cardId":"<抽到的卡片id>"}}；缺省 device 用 IP 兜底。
     * 返回 {@code {ok, usedToday, remaining, allowDuplicates}}。
     */
    /**
     * 兼容入口：GET /cardflip/api/record?device=..&cardId=..
     * （Spring Security 的 CSRF filter 只拦 POST/PUT/PATCH/DELETE，GET 不受影响 ⇒
     *   即使插件端点路由不可用，抽卡上报也能落库，配额仍然生效）
     */
    Mono<ServerResponse> recordByGet(ServerRequest request) {
        var device = request.queryParam("device").filter(s -> !s.isBlank()).orElse("");
        var cardId = request.queryParam("cardId").filter(s -> !s.isBlank()).orElse("");
        var effectiveDevice = device.isBlank() ? identityOf(request) : device.trim();
        return recordOne(effectiveDevice, cardId).flatMap(this::jsonResponse);
    }




    /** 记录一次抽卡并返回结果体（POST / GET 共用）。 */
    private Mono<Map<String, Object>> recordOne(String identity, String cardId) {
        return setting.get()
            .flatMap(cfg -> drawStore.drawnToday(identity)
                .map(drawn -> {
                    Map<String, Object> body = new LinkedHashMap<>();
                    if (cfg.getDailyDrawLimit() > 0 && drawn.size() >= cfg.getDailyDrawLimit()) {
                        body.put("ok", false);
                        body.put("reason", "quota_exhausted");
                        body.put("message", cfg.getQuotaExhaustedMessage());
                        body.put("usedToday", drawn.size());
                        body.put("remaining", 0);
                        body.put("allowDuplicates", cfg.isAllowDuplicates());
                        return body;
                    }
                    int used = drawn.size() + 1;
                    body.put("ok", true);
                    body.put("usedToday", used);
                    body.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                        : Math.max(0, cfg.getDailyDrawLimit() - used));
                    body.put("allowDuplicates", cfg.isAllowDuplicates());
                    return body;
                })
                .flatMap(body -> Boolean.TRUE.equals(body.get("ok"))
                    ? drawStore.recordDraw(identity, cardId)
                        .then(statsStore.incrementTotal(drawStore.todayDrawTotal().map(Integer::longValue)))
                        .map(total -> {
                            body.put("totalDrawCount", total);
                            return body;
                        })
                        // 累计计数写入偶发冲突失败时不影响用户正常抽卡与每日额度结果
                        .onErrorResume(e -> {
                            org.slf4j.LoggerFactory.getLogger(CardFlipRouter.class)
                                .warn("累计抽卡计数累加失败，降级返回当前值: {}", e.toString());
                            return statsStore.get().map(s -> {
                                body.put("totalDrawCount", s.totalDrawCount());
                                return body;
                            });
                        })
                    : Mono.just(body)))
            .defaultIfEmpty(new LinkedHashMap<String, Object>());
    }

    Mono<ServerResponse> record(ServerRequest request) {
        var identity = identityOf(request);
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var device = body.get("device");
                var cardId = body.get("cardId");
                var effectiveId = (device != null && !device.toString().isBlank())
                    ? device.toString().trim() : identity;
                var card = cardId == null ? "" : cardId.toString();
                return recordOne(effectiveId, card).flatMap(this::jsonResponse);
            });
    }

    private Mono<ServerResponse> jsonResponse(Map<String, Object> body) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
    }

    /**
     * 抽卡身份：优先客户端 device 参数（查询串或请求头），其次客户端 IP。
     * <p>device 必须在「上报」与「查状态」两条链路上取值一致，
     * 否则会出现「上报记在设备 ID 上、查状态按 IP 查」⇒ 额度永远显示没用完。</p>
     */
    private String identityOf(ServerRequest request) {
        var fromQuery = request.queryParam("device")
            .map(String::trim).filter(s -> !s.isBlank()).orElse("");
        if (!fromQuery.isEmpty()) {
            return fromQuery;
        }
        var fromHeader = request.headers().firstHeader("X-Cardflip-Device");
        if (fromHeader != null && !fromHeader.isBlank()) {
            return fromHeader.trim();
        }
        return ClientIpUtils.of(request);
    }

    private Map<String, Object> assemble(List<GoodnightLetterView> letters, List<SignupView> signups) {
        // 官方来信不进卡池：只组装用户报名时写的交换晚安（Signup.spec.wish）
        var cards = buildExchangeCards(signups);
        var body = new LinkedHashMap<String, Object>();
        body.put("source", "PluginGoodnight (read-only)");
        body.put("letterTasks", letters.size());
        body.put("signups", signups.size());
        body.put("count", cards.size());
        body.put("cards", cards);
        return body;
    }

    /**
     * 把交换晚安报名组装成卡片行（只读，排除未填写 wish 与 reject/fail 状态）。
     * 单独抽出供 /api/cards 与 /api/my-card 共用，保证同一条报名的卡 id（gn-exchange-n1/n2-*）完全一致。
     */
    private List<Map<String, Object>> buildExchangeCards(List<SignupView> signups) {
        var cards = new ArrayList<Map<String, Object>>();
        var exchangeSeq = new int[] {0, 0};
        for (var signup : signups) {
            var spec = signup.getSpec();
            if (spec == null || spec.getWish() == null || spec.getWish().isBlank()) {
                continue;
            }
            var status = spec.getStatus() == null ? "" : spec.getStatus().toLowerCase(Locale.ROOT);
            if (status.contains("reject") || status.contains("fail")) {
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
            // 防伪码：报名实体创建时生成的唯一 name（UUID），只读透出，不改 goodnight 数据
            row.put("code", signup.getMetadata().getName() == null ? "" : signup.getMetadata().getName());
            row.put("source", "PluginGoodnight/Signup:" + signup.getMetadata().getName());
            cards.add(row);
        }
        return cards;
    }

    /**
     * GET /cardflip/api/my-card?email=...：按邮箱只读匹配 PluginGoodnight 报名信息。
     * 只回 { found, card? }（card 字段与 /api/cards 完全一致），不回传邮箱或他人报名信息。
     */
    private Mono<ServerResponse> myCard(ServerRequest request) {
        var email = request.queryParam("email").map(String::trim).orElse("");
        if (email.isEmpty()) {
            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("found", false));
        }
        return client.listAll(SignupView.class, ListOptions.builder().build(), Sort.unsorted())
            .collectList()
            .defaultIfEmpty(List.of())
            .flatMap(signups -> {
                var rows = buildExchangeCards(signups);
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
                            matched = row;
                            break;
                        }
                    }
                    if (matched != null) {
                        break;
                    }
                }
                var body = new LinkedHashMap<String, Object>();
                body.put("found", matched != null);
                if (matched != null) {
                    body.put("card", matched);
                }
                return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
            })
            .onErrorResume(e -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("found", false, "error", String.valueOf(e.getMessage()))));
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
