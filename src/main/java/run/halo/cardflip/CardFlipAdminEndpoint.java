package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * cardflip 后台「抽卡」管理页端点：累计统计、单独清零、全部抽卡设置与前台文案读写。
 *
 * <p>挂在独立 API 组 {@code /apis/api.cardflip.halo.run/v1alpha1/...} 下（与公开前台接口隔离）：
 * Halo 对该前缀执行登录 + RBAC 鉴权，规则见 {@code extensions/roleTemplate.yaml}，
 * 匿名访客与未授权角色均返回 401/403/302，只有管理员能访问。</p>
 *
 * <p>所有写入按白名单校字段、严格校验布尔/数值、错误信息脱敏，且仅在乐观锁冲突时重试。</p>
 */
@Component
public class CardFlipAdminEndpoint implements CustomEndpoint {

    private static final String SETTINGS_CM = "plugin-cardflip-configmap";
    private static final int MAX_TEXT_LEN = 200;
    private static final int MAX_PAGE_URL_LEN = 500;
    private static final int MAX_DAILY_LIMIT = 100000;
    private static final int MAX_ATTEMPTS = 5;
    private static final Set<String> BASIC_KEYS = Set.of(
        "dailyDrawLimit", "allowDuplicates", "allowResetArchive", "quotaExhaustedMessage", "pageUrl");
    private static final Logger log = LoggerFactory.getLogger(CardFlipAdminEndpoint.class);
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ReactiveExtensionClient client;
    private final CardFlipDrawStore drawStore;
    private final CardFlipStatsStore statsStore;

    public CardFlipAdminEndpoint(ReactiveExtensionClient client,
                                 CardFlipDrawStore drawStore, CardFlipStatsStore statsStore) {
        this.client = client;
        this.drawStore = drawStore;
        this.statsStore = statsStore;
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.cardflip.halo.run/v1alpha1");
    }

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        return RouterFunctions.route()
            .GET("/draw-stats", this::getStats)
            .DELETE("/draw-stats", this::resetStats)
            .DELETE("/draw-records/bad", this::repairDrawRecords)
            .PUT("/allow-reset-archive", this::updateAllowResetArchive)
            .GET("/settings", this::getSettings)
            .PUT("/settings", this::saveSettings)
            .build();
    }

    private Mono<ServerResponse> getStats(ServerRequest request) {
        Mono<Integer> todayMono = drawStore.todayDrawTotal();
        return todayMono.flatMap(today -> Mono.zip(
                statsStore.ensureInitialized(Mono.just(today.longValue())),
                Mono.just(today),
                readAllowResetArchiveRaw()
            ))
            .flatMap(t -> {
                var stats = t.getT1();
                var body = buildStatsBody(stats.isUnknown() ? null : stats.totalDrawCount(),
                    stats.updatedAt(), t.getT2(), t.getT3());
                if (stats.corrupted()) {
                    body.put("statsStatus", "corrupted");
                    body.put("error", "累计统计数据异常，已保留原值且未自动回填，请人工核查");
                } else if (stats.readFailed()) {
                    body.put("statsStatus", "read_error");
                    body.put("error", "累计统计读取失败，请稍后重试");
                }
                return okJson(body);
            });
    }

    private Mono<ServerResponse> resetStats(ServerRequest request) {
        return statsStore.resetTotal()
            .flatMap(v -> Mono.zip(Mono.just(v), drawStore.todayDrawTotal(), readAllowResetArchiveRaw()))
            .flatMap(t -> {
                var body = buildStatsBody(t.getT1(), "", t.getT2(), t.getT3());
                body.put("resetOk", true);
                return okJson(body);
            })
            .onErrorResume(e -> {
                log.warn("重置累计抽卡统计失败", e);
                return errorJson(500, "重置统计失败，请稍后重试");
            });
    }

    /** 站长自助清理当日损坏抽卡条目（HALO-294）；仅删坏键，不动正常额度/去重/明细。 */
    private Mono<ServerResponse> repairDrawRecords(ServerRequest request) {
        return drawStore.repairCorruptedRecords()
            .flatMap(removed -> {
                if (removed > 0) {
                    log.warn("管理员清理损坏抽卡记录条目数: {}", removed);
                }
                return okJson(Map.of("ok", true, "removed", removed));
            })
            .onErrorResume(e -> {
                log.warn("清理损坏抽卡记录失败", e);
                return errorJson(500, "清理损坏记录失败，请稍后重试");
            });
    }

    private Map<String, Object> buildStatsBody(Long total, String updatedAt, int today, boolean allowResetArchive) {
        var body = new LinkedHashMap<String, Object>();
        body.put("totalDrawCount", total);
        body.put("todayDrawCount", today);
        body.put("allowResetArchive", allowResetArchive);
        body.put("updatedAt", updatedAt == null ? "" : updatedAt);
        return body;
    }

    private Mono<ServerResponse> getSettings(ServerRequest request) {
        return readSettingsMaps().flatMap(this::okJson)
            .onErrorResume(e -> {
                log.warn("读取抽卡设置失败", e);
                return errorJson(500, "读取设置失败，请稍后重试");
            });
    }

    private Mono<ServerResponse> saveSettings(ServerRequest request) {
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                String error = validateSettingsPatch(body);
                if (error != null) {
                    return errorJson(HttpStatus.BAD_REQUEST.value(), error);
                }
                return updateSettingsMaps(body, 0)
                    .flatMap(maps -> {
                        maps.put("ok", true);
                        return okJson(maps);
                    });
            })
            .onErrorResume(e -> {
                log.warn("保存抽卡设置失败", e);
                return errorJson(500, "保存设置失败，请稍后重试");
            });
    }

    /** 对显式传入的字段做严格校验；非法输入直接 400，不静默把开关关掉或把额度置 0。 */
    private static String validateSettingsPatch(Map<?, ?> body) {
        Object basic = body.get("basic");
        if (basic == null) {
            return null;
        }
        if (!(basic instanceof Map<?, ?> m)) {
            return "basic 配置格式不正确";
        }
        if (m.containsKey("allowResetArchive") && parseStrictBool(m.get("allowResetArchive")) == null) {
            return "allowResetArchive 必须为布尔值";
        }
        if (m.containsKey("allowDuplicates") && parseStrictBool(m.get("allowDuplicates")) == null) {
            return "allowDuplicates 必须为布尔值";
        }
        if (m.containsKey("dailyDrawLimit")) {
            Integer limit = parseStrictInt(m.get("dailyDrawLimit"));
            if (limit == null || limit < 0 || limit > MAX_DAILY_LIMIT) {
                return "dailyDrawLimit 必须为 0 到 " + MAX_DAILY_LIMIT + " 之间的整数";
            }
        }
        // pageUrl 超长在 sanitizeBasic 中截断到 MAX_PAGE_URL_LEN，不拒绝整个保存请求
        return null;
    }

    private Mono<Map<String, Object>> readSettingsMaps() {
        return client.fetch(ConfigMap.class, SETTINGS_CM)
            .map(cm -> buildSettingsMaps(cm.getData()))
            .defaultIfEmpty(buildSettingsMaps(null));
    }

    private Mono<Map<String, Object>> updateSettingsMaps(Map<?, ?> body, int attempt) {
        return client.fetch(ConfigMap.class, SETTINGS_CM)
            .defaultIfEmpty(defaultSettingsCm())
            .flatMap(cm -> {
                Map<String, String> data = cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
                Map<String, Object> merged = buildSettingsMaps(data);
                Object basicPatch = body.get("basic");
                Object copyPatch = body.get("copy");
                Map<String, Object> basic = sanitizeBasic(
                    basicPatch instanceof Map<?, ?> bm ? bm : null,
                    castMap(merged.get("basic"))
                );
                Map<String, Object> copy = sanitizeCopy(
                    copyPatch instanceof Map<?, ?> cm2 ? cm2 : null,
                    castMap(merged.get("copy"))
                );
                try {
                    data.put("basic", MAPPER.writeValueAsString(basic));
                    data.put("copy", MAPPER.writeValueAsString(copy));
                } catch (Exception e) {
                    return Mono.<Map<String, Object>>error(e);
                }
                cm.setData(data);
                boolean isNew = cm.getMetadata() == null || cm.getMetadata().getName() == null;
                if (isNew) {
                    cm.setMetadata(defaultSettingsCm().getMetadata());
                }
                Mono<ConfigMap> write = isNew ? client.create(cm) : client.update(cm);
                return write.map(saved -> buildSettingsMaps(saved.getData()));
            })
            .onErrorResume(e -> CardFlipStatsStore.isOptimisticConflict(e) && attempt < MAX_ATTEMPTS
                ? Mono.delay(Duration.ofMillis(60L * (attempt + 1))).then(updateSettingsMaps(body, attempt + 1))
                : Mono.<Map<String, Object>>error(e));
    }

    private static ConfigMap defaultSettingsCm() {
        ConfigMap cm = new ConfigMap();
        var meta = new run.halo.app.extension.Metadata();
        meta.setName(SETTINGS_CM);
        cm.setMetadata(meta);
        cm.setData(new HashMap<>());
        return cm;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Object o) {
        return o instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    private Map<String, Object> buildSettingsMaps(Map<String, String> data) {
        Map<String, Object> basicBase = defaultBasicMap();
        Map<String, Object> copyBase = defaultCopyMap();
        if (data != null) {
            mergeRaw(data.get("basic"), basicBase);
            mergeRaw(data.get("copy"), copyBase);
        }
        Map<String, Object> basic = sanitizeBasic(basicBase, defaultBasicMap());
        Map<String, Object> copy = sanitizeCopy(copyBase, defaultCopyMap());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("basic", basic);
        result.put("copy", copy);
        return result;
    }

    private void mergeRaw(String raw, Map<String, Object> target) {
        if (raw == null || raw.isBlank()) return;
        try {
            Map<?, ?> parsed = MAPPER.readValue(raw, Map.class);
            parsed.forEach((k, v) -> {
                String key = String.valueOf(k);
                if (target.containsKey(key)) {
                    target.put(key, v);
                }
            });
        } catch (Exception e) {
            log.warn("忽略损坏的设置分组 JSON");
        }
    }

    private Map<String, Object> defaultBasicMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("dailyDrawLimit", 5);
        m.put("allowDuplicates", false);
        m.put("allowResetArchive", true);
        m.put("quotaExhaustedMessage", "今日抽卡次数已用完，明天再来吧。");
        m.put("pageUrl", "");
        return m;
    }

    private Map<String, Object> defaultCopyMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("tearHint", "撕开今晚的信");
        m.put("hintEnter", "撕开这包抽 1 封晚安信，翻开后点开可滚动读全文");
        m.put("hintZoom", "点击卡片可放大");
        m.put("btnFlip", "翻开这封信");
        m.put("btnCollect", "收下卡片");
        m.put("btnBack", "返回陈列");
        m.put("bannerKicker", "2027晚安计划");
        m.put("bannerTitle", "点击卡片翻转");
        m.put("packTag", "晚安计划");
        return m;
    }

    /** 只保留白名单键，额外键绝不落盘；pageUrl 限长，文本限 200。 */
    private Map<String, Object> sanitizeBasic(Map<?, ?> patch, Map<String, Object> base) {
        Map<String, Object> out = new LinkedHashMap<>(defaultBasicMap());
        if (base != null) {
            base.forEach((k, v) -> {
                if (BASIC_KEYS.contains(k)) out.put(k, v);
            });
        }
        if (patch != null) {
            for (String key : BASIC_KEYS) {
                if (patch.containsKey(key)) out.put(key, patch.get(key));
            }
        }
        out.put("dailyDrawLimit", parseNonNegativeInt(out.get("dailyDrawLimit"), 5));
        Boolean allowDuplicates = parseStrictBool(out.get("allowDuplicates"));
        out.put("allowDuplicates", allowDuplicates != null ? allowDuplicates : false);
        Boolean allowResetArchive = parseStrictBool(out.get("allowResetArchive"));
        out.put("allowResetArchive", allowResetArchive != null ? allowResetArchive : true);
        out.put("quotaExhaustedMessage", cleanText(out.get("quotaExhaustedMessage"),
            "今日抽卡次数已用完，明天再来吧。"));
        String pageUrl = out.get("pageUrl") == null ? "" : String.valueOf(out.get("pageUrl")).trim();
        out.put("pageUrl", pageUrl.length() > MAX_PAGE_URL_LEN
            ? pageUrl.substring(0, MAX_PAGE_URL_LEN) : pageUrl);
        return out;
    }

    private Map<String, Object> sanitizeCopy(Map<?, ?> patch, Map<String, Object> base) {
        Map<String, Object> defaults = defaultCopyMap();
        Map<String, Object> out = new LinkedHashMap<>(defaults);
        if (base != null) out.putAll(base);
        if (patch != null) {
            for (String key : defaults.keySet()) {
                if (patch.containsKey(key)) out.put(key, patch.get(key));
            }
        }
        for (String key : defaults.keySet()) {
            out.put(key, cleanText(out.get(key), String.valueOf(defaults.get(key))));
        }
        return out;
    }

    private static Integer parseStrictInt(Object v) {
        if (v == null) return null;
        if (v instanceof Number n) {
            double d = n.doubleValue();
            if (!Double.isFinite(d) || d != Math.rint(d)) return null;
            return (int) d;
        }
        String s = String.valueOf(v).trim();
        if (s.isEmpty()) return null;
        try {
            return Integer.parseInt(s);
        } catch (Exception e) {
            return null;
        }
    }

    private static int parseNonNegativeInt(Object v, int fallback) {
        Integer parsed = parseStrictInt(v);
        if (parsed == null) return fallback;
        return Math.max(0, Math.min(MAX_DAILY_LIMIT, parsed));
    }

    /** 严格解析布尔；"null" / 缺失 / 非布尔一律返回 null，不静默当成 false。 */
    private static Boolean parseStrictBool(Object v) {
        if (v instanceof Boolean b) return b;
        if (v == null) return null;
        String s = String.valueOf(v).trim();
        if ("true".equalsIgnoreCase(s)) return true;
        if ("false".equalsIgnoreCase(s)) return false;
        return null;
    }

    private static String cleanText(Object v, String fallback) {
        String s = v == null ? "" : String.valueOf(v).trim();
        if (s.isEmpty()) s = fallback;
        return s.length() > MAX_TEXT_LEN ? s.substring(0, MAX_TEXT_LEN) : s;
    }

    private Mono<ServerResponse> updateAllowResetArchive(ServerRequest request) {
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                Boolean value = parseStrictBool(body.get("allowResetArchive"));
                if (value == null) {
                    return errorJson(HttpStatus.BAD_REQUEST.value(), "allowResetArchive 必须为 true 或 false");
                }
                return writeAllowResetArchive(value, 0)
                    .then(Mono.defer(() -> Mono.zip(statsStore.get(), drawStore.todayDrawTotal(), Mono.just(value))))
                    .flatMap(t -> {
                        var stats = t.getT1();
                        var resp = buildStatsBody(stats.isUnknown() ? null : stats.totalDrawCount(),
                            stats.updatedAt(), t.getT2(), t.getT3());
                        resp.put("ok", true);
                        return okJson(resp);
                    });
            })
            .onErrorResume(e -> {
                log.warn("保存前台重置存档开关失败", e);
                return errorJson(500, "保存开关失败，请稍后重试");
            });
    }

    /** 直接读 ConfigMap，避免后台保存后 informer 尚未刷新时看到旧值。 */
    private Mono<Boolean> readAllowResetArchiveRaw() {
        return client.fetch(ConfigMap.class, SETTINGS_CM)
            .map(cm -> {
                Boolean parsed = parseBasicBoolean(cm.getData());
                return parsed != null ? parsed : false;
            })
            .defaultIfEmpty(false)
            .onErrorResume(e -> {
                log.warn("读取前台重置存档开关失败，按保守关闭处理: {}", e.toString());
                return Mono.just(false);
            });
    }

    private Boolean parseBasicBoolean(Map<String, String> data) {
        if (data == null || data.get("basic") == null) return null;
        try {
            Map<?, ?> m = MAPPER.readValue(data.get("basic"), Map.class);
            return parseStrictBool(m.get("allowResetArchive"));
        } catch (Exception e) {
            log.warn("解析前台重置存档开关失败，按保守关闭处理");
            return false;
        }
    }

    /** 只修改 basic 组里的 allowResetArchive 字段，保留其它设置与 copy 组不动。 */
    private Mono<Void> writeAllowResetArchive(boolean value, int attempt) {
        return client.fetch(ConfigMap.class, SETTINGS_CM)
            .defaultIfEmpty(defaultSettingsCm())
            .flatMap(cm -> {
                Map<String, String> data = cm.getData() == null
                    ? new HashMap<>() : new HashMap<>(cm.getData());
                Map<String, Object> basic = new LinkedHashMap<>(defaultBasicMap());
                mergeRaw(data.get("basic"), basic);
                basic.put("allowResetArchive", value);
                try {
                    data.put("basic", MAPPER.writeValueAsString(sanitizeBasic(basic, defaultBasicMap())));
                } catch (Exception e) {
                    return Mono.<ConfigMap>error(e);
                }
                cm.setData(data);
                boolean isNew = cm.getMetadata() == null || cm.getMetadata().getName() == null;
                if (isNew) {
                    cm.setMetadata(defaultSettingsCm().getMetadata());
                }
                return isNew ? client.create(cm) : client.update(cm);
            })
            .then()
            .onErrorResume(e -> CardFlipStatsStore.isOptimisticConflict(e) && attempt < MAX_ATTEMPTS
                ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                    .then(writeAllowResetArchive(value, attempt + 1))
                : Mono.error(e));
    }

    private Mono<ServerResponse> okJson(Map<String, Object> body) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(body);
    }

    private Mono<ServerResponse> errorJson(int status, String msg) {
        return ServerResponse.status(status).contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("error", msg == null ? "请求失败" : msg));
    }
}
