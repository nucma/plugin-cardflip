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
 *   <li>GET /cardflip              → 抽卡翻信首页（22 个彩色卡包半圆陈列）</li>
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

    private final RouterFunction<ServerResponse> delegate;

    public CardFlipRouter(ReactiveExtensionClient client, CardFlipSetting setting, CardFlipDrawStore drawStore) {
        org.slf4j.LoggerFactory.getLogger(CardFlipRouter.class).info("CardFlipRouter bean created");
        this.client = client;
        this.setting = setting;
        this.drawStore = drawStore;
        this.delegate = RouterFunctions.route()
            .GET(PREFIX, this::page)
            .GET(PREFIX + "/api/cards", this::cards)
            .GET(PREFIX + "/api/state", this::state)
            .POST(PREFIX + "/api/record", this::record)
            .GET(PREFIX + "/**", this::asset)
            .build();
    }

    @Override
    public Mono<HandlerFunction<ServerResponse>> route(ServerRequest request) {
        org.slf4j.LoggerFactory.getLogger(CardFlipRouter.class).info("CardFlipRouter route: {}", request.path());
        return delegate.route(request);
    }

    /* ---------------- 页面与静态资源 ---------------- */

    private Mono<ServerResponse> page(ServerRequest request) {
        return Mono.fromCallable(() -> readText(BASE_DIR + "index.html"))
            .flatMap(html -> ServerResponse.ok().contentType(MediaType.TEXT_HTML).bodyValue(html))
            .onErrorResume(e -> ServerResponse.notFound().build());
    }

    private Mono<ServerResponse> asset(ServerRequest request) {
        var path = request.path();
        var relative = path.length() > PREFIX.length() ? path.substring(PREFIX.length()) : "/";
        while (relative.startsWith("/")) {
            relative = relative.substring(1);
        }
        if (relative.isEmpty() || "index.html".equals(relative)) {
            return page(request);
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
    private Mono<ServerResponse> record(ServerRequest request) {
        var identity = identityOf(request);
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var device = body.get("device");
                var cardId = body.get("cardId");
                var effectiveId = (device != null && !device.toString().isBlank())
                    ? device.toString().trim() : identity;
                var card = cardId == null ? "" : cardId.toString();
                return setting.get().flatMap(cfg -> drawStore.drawnToday(effectiveId)
                    .flatMap(drawn -> {
                        if (cfg.getDailyDrawLimit() > 0 && drawn.size() >= cfg.getDailyDrawLimit()) {
                            var full = new LinkedHashMap<String, Object>();
                            full.put("ok", false);
                            full.put("reason", "quota_exhausted");
                            full.put("message", cfg.getQuotaExhaustedMessage());
                            full.put("usedToday", drawn.size());
                            full.put("remaining", 0);
                            full.put("allowDuplicates", cfg.isAllowDuplicates());
                            return jsonResponse(full);
                        }
                        return drawStore.recordDraw(effectiveId, card)
                            .then(Mono.defer(() -> {
                                var done = new LinkedHashMap<String, Object>();
                                int used = drawn.size() + 1;
                                done.put("ok", true);
                                done.put("usedToday", used);
                                done.put("remaining", cfg.getDailyDrawLimit() <= 0 ? -1
                                    : Math.max(0, cfg.getDailyDrawLimit() - used));
                                done.put("allowDuplicates", cfg.isAllowDuplicates());
                                return jsonResponse(done);
                            }));
                    }));
            });
    }

    private Mono<ServerResponse> jsonResponse(Map<String, Object> body) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
    }

    /** 抽卡身份：优先客户端 device 参数，其次客户端 IP。 */
    private String identityOf(ServerRequest request) {
        return ClientIpUtils.of(request);
    }

    private Map<String, Object> assemble(List<GoodnightLetterView> letters, List<SignupView> signups) {
        var cards = new ArrayList<Map<String, Object>>();
        var nightSeq = new int[] {0, 0};

        // 1) 官方来信：GoodnightLetter.spec.letters[]；没有多封时退回 mailBody / 单封
        for (var task : letters) {
            var spec = task.getSpec();
            if (spec == null) {
                continue;
            }
            var night = nightOf(spec.getTitle());
            var bodies = new ArrayList<String>();
            var titles = new ArrayList<String>();
            if (spec.getLetters() != null) {
                for (var letter : spec.getLetters()) {
                    var text = stripHtml(letter.getBody() == null ? "" : letter.getBody());
                    if (!text.isBlank()) {
                        bodies.add(text);
                        titles.add(letter.getTitle() == null ? "" : letter.getTitle());
                    }
                }
            }
            if (bodies.isEmpty()) {
                var text = stripHtml(spec.getMailBody() == null ? "" : spec.getMailBody());
                if (!text.isBlank()) {
                    bodies.add(text);
                    titles.add(spec.getTitle() == null ? "" : spec.getTitle());
                }
            }
            for (var i = 0; i < bodies.size(); i += 1) {
                nightSeq[night - 1] += 1;
                var no = nightSeq[night - 1];
                var row = new LinkedHashMap<String, Object>();
                row.put("id", "gn-letter-%s-%d".formatted(night == 1 ? "n1" : "n2", no));
                row.put("kind", "letter");
                row.put("night", night);
                row.put("no", no);
                row.put("title", titles.get(i));
                row.put("body", bodies.get(i));
                row.put("signer", "晚安计划");
                row.put("rarity", no % 5 == 0 ? "ultra" : (no % 2 == 0 ? "holo" : "rare"));
                row.put("source", "PluginGoodnight/GoodnightLetter:" + task.getMetadata().getName());
                cards.add(row);
            }
        }

        // 2) 交换晚安：Signup.spec.wish（只读，且排除未通过/未填写）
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
            // 晚次：优先取 sentAt/创建时间排序交替，实际按报名序号轮转分到两晚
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

        var body = new LinkedHashMap<String, Object>();
        body.put("source", "PluginGoodnight (read-only)");
        body.put("letterTasks", letters.size());
        body.put("signups", signups.size());
        body.put("count", cards.size());
        body.put("cards", cards);
        return body;
    }

    private static int nightOf(String title) {
        var t = title == null ? "" : title;
        return (t.contains("二") || t.contains("2")) ? 2 : 1;
    }

    private static String stripHtml(String html) {
        if (html == null || html.isBlank()) {
            return "";
        }
        var text = html
            .replaceAll("(?is)<(script|style)[^>]*>.*?</\\1>", " ")
            .replaceAll("(?i)<br\\s*/?>", "\n")
            .replaceAll("(?i)</(p|div|li|tr|h[1-6])>", "\n")
            .replaceAll("<[^>]+>", " ")
            .replace("&nbsp;", " ")
            .replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&#39;", "'");
        text = text.replaceAll("[\\t\\x0B\\f\\r]+", " ").replaceAll(" *\\n *", "\n");
        text = text.replaceAll("\\n{3,}", "\n\n").replaceAll("[ ]{2,}", " ");
        return text.trim();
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
