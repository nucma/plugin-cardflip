package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import reactor.core.publisher.Mono;

/**
 * 全站累计抽卡计数存储（后台统计用）。
 *
 * <p>单独放在独立 ConfigMap {@code cardflip-draw-stats} 中：</p>
 * <ul>
 *   <li>不放 {@code plugin-cardflip-configmap}：后台保存设置会改写它的 data，不能把计数放进去；</li>
 *   <li>不放 {@code cardflip-draw-records}：每日抽卡记录每次写入都会清理非当天 key，且属于每日额度数据；</li>
 *   <li>用户在前台点「重置存档」只清空浏览器 localStorage，完全不会触碰服务端这份累计计数。</li>
 * </ul>
 *
 * <p>首次初始化（升级前从未写过 {@code stats} key）时，以「今日已记录抽卡」为基数回填，
 * 避免升级当天已经出现几十次抽卡、累计总数却从 0 开始的问题；管理员手动清零后 {@code stats} key 已存在，
 * 之后不会再触发回填。</p>
 */
@Component
public class CardFlipStatsStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-stats";
    private static final String DATA_KEY = "stats";
    private static final String ZONE = "Asia/Shanghai";

    private static final Logger log = LoggerFactory.getLogger(CardFlipStatsStore.class);
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ReactiveExtensionClient client;

    public CardFlipStatsStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    public record TotalStats(long totalDrawCount, String updatedAt) {
    }

    public Mono<TotalStats> get() {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(cm -> Mono.justOrEmpty(parseOrNull(cm.getData())))
            .defaultIfEmpty(new TotalStats(0L, ""))
            .onErrorReturn(new TotalStats(0L, ""));
    }

    /**
     * 首次读取时若尚未初始化（ConfigMap 不存在或没有 stats key），用今日已记录抽卡数回填并落盘；
     * 已初始化过（包括管理员已手动清零）则原样返回，不覆盖。
     */
    public Mono<TotalStats> ensureInitialized(Mono<Long> todayTotalMono) {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(cm -> Mono.justOrEmpty(parseOrNull(cm.getData())))
            .switchIfEmpty(Mono.defer(() -> todayTotalMono.flatMap(today -> writeInitial(Math.max(0L, today), 0))));
    }

    /** 用户每完成一次有效抽卡（未被每日限额拦截）+1；首次初始化时自动带上今日此前已抽基数。 */
    public Mono<Long> incrementTotal(Mono<Long> todayTotalMono) {
        return todayTotalMono
            .flatMap(today -> updateCount(current -> current.totalDrawCount() + 1, Math.max(0L, today - 1L), 0))
            .map(TotalStats::totalDrawCount);
    }

    /** 管理员在后台单独清零「累计抽卡次数」；不影响每日已用次数，也不影响用户本地存档。 */
    public Mono<Long> resetTotal() {
        return updateCount(current -> 0L, 0L, 0)
            .map(TotalStats::totalDrawCount);
    }

    @FunctionalInterface
    private interface CounterOp {
        long apply(TotalStats current);
    }

    private Mono<TotalStats> writeInitial(long initialValue, int attempt) {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(cm -> {
                TotalStats existing = parseOrNull(cm.getData());
                if (existing != null) {
                    return Mono.just(existing);
                }
                return saveCount(cm, initialValue);
            })
            .switchIfEmpty(Mono.defer(() -> {
                ConfigMap fresh = new ConfigMap();
                Metadata meta = new Metadata();
                meta.setName(CONFIG_MAP_NAME);
                fresh.setMetadata(meta);
                fresh.setData(new HashMap<>());
                return saveCount(fresh, initialValue);
            }))
            .onErrorResume(e -> retryable(attempt, e)
                ? Mono.delay(Duration.ofMillis(60L * (attempt + 1))).then(writeInitial(initialValue, attempt + 1))
                : Mono.error(e));
    }

    private Mono<TotalStats> saveCount(ConfigMap cm, long value) {
        String ts = OffsetDateTime.now(ZoneId.of(ZONE)).toString();
        Map<String, String> data = cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("totalDrawCount", Math.max(0L, value));
        payload.put("updatedAt", ts);
        try {
            data.put(DATA_KEY, MAPPER.writeValueAsString(payload));
        } catch (Exception e) {
            return Mono.error(e);
        }
        cm.setData(data);
        boolean isNew = cm.getMetadata() == null || cm.getMetadata().getName() == null;
        if (isNew) {
            Metadata meta = new Metadata();
            meta.setName(CONFIG_MAP_NAME);
            cm.setMetadata(meta);
        }
        Mono<ConfigMap> write = isNew ? client.create(cm) : client.update(cm);
        return write.map(saved -> new TotalStats(Math.max(0L, value), ts));
    }

    private Mono<TotalStats> updateCount(CounterOp op, long initBase, int attempt) {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .defaultIfEmpty(new ConfigMap())
            .flatMap(cm -> {
                TotalStats parsed = parseOrNull(cm.getData());
                TotalStats cur = parsed != null ? parsed : new TotalStats(initBase, "");
                return saveCount(cm, Math.max(0L, op.apply(cur)));
            })
            .onErrorResume(e -> retryable(attempt, e)
                ? Mono.delay(Duration.ofMillis(50L * (attempt + 1))).then(updateCount(op, initBase, attempt + 1))
                : Mono.error(e));
    }

    private boolean retryable(int attempt, Throwable e) {
        if (attempt >= 6) {
            log.warn("累计抽卡计数写入失败: {}", e.toString());
            return false;
        }
        log.debug("累计抽卡计数写入重试第 {} 次: {}", attempt + 1, e.toString());
        return true;
    }

    private TotalStats parseOrNull(Map<String, String> data) {
        if (data == null) {
            return null;
        }
        String raw = data.get(DATA_KEY);
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            Map<?, ?> m = MAPPER.readValue(raw, Map.class);
            Object n = m.get("totalDrawCount");
            long count = n instanceof Number num ? num.longValue() : Long.parseLong(String.valueOf(n));
            Object ts = m.get("updatedAt");
            return new TotalStats(Math.max(0L, count), ts == null ? "" : ts.toString());
        } catch (Exception e) {
            return null;
        }
    }
}
