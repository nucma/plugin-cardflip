package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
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
 * <p>读取结果严格区分「从未初始化（无 ConfigMap 且无 stats key）」「数据损坏」「读失败」与「正常」四态：
 * 仅在确认从未初始化时按今日已记录抽卡回填一次并写入初始化标记；数据损坏时保留原值并告警，
 * 绝不自动回填或覆盖；读失败时返回未知哨兵，不在后台显示 0；写入仅在乐观锁冲突时重试，
 * 避免写成功但响应失败时重复 +1。</p>
 */
@Component
public class CardFlipStatsStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-stats";
    private static final String DATA_KEY = "stats";
    private static final String INITIALIZED_MARKER = "initializedAt";
    private static final String ZONE = "Asia/Shanghai";
    private static final int MAX_ATTEMPTS = 6;

    private static final Logger log = LoggerFactory.getLogger(CardFlipStatsStore.class);
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ReactiveExtensionClient client;

    public CardFlipStatsStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    /** {@code totalDrawCount < 0} 表示未知（损坏或读失败），禁止把它当成 0 展示或继续累加。 */
    public record TotalStats(long totalDrawCount, String updatedAt, boolean corrupted, boolean readFailed) {

        public TotalStats(long totalDrawCount, String updatedAt) {
            this(totalDrawCount, updatedAt, false, false);
        }

        public static TotalStats corruptedStats() {
            return new TotalStats(-1L, "", true, false);
        }

        public static TotalStats readFailedStats() {
            return new TotalStats(-1L, "", false, true);
        }

        public boolean isUnknown() {
            return totalDrawCount < 0;
        }
    }

    private enum State {
        OK, ABSENT, CORRUPTED, FAILED
    }

    private record StatsSnapshot(State state, ConfigMap cm, TotalStats stats, boolean cmExists) {
        static StatsSnapshot absent(ConfigMap cm, boolean cmExists) {
            return new StatsSnapshot(State.ABSENT, cm, null, cmExists);
        }

        static StatsSnapshot corrupted(ConfigMap cm) {
            return new StatsSnapshot(State.CORRUPTED, cm, null, true);
        }

        static StatsSnapshot failed() {
            return new StatsSnapshot(State.FAILED, null, null, false);
        }
    }

    /** 读取累计统计：不存在→0，正常→原值，损坏→未知并告警，读失败→未知并告警。 */
    public Mono<TotalStats> get() {
        return readSnapshot().map(snap -> switch (snap.state()) {
            case OK -> snap.stats();
            case ABSENT -> new TotalStats(0L, "");
            case CORRUPTED -> TotalStats.corruptedStats();
            case FAILED -> TotalStats.readFailedStats();
        });
    }

    /**
     * 首次读取时若确认从未初始化（无 ConfigMap 且无 stats key），用今日已记录抽卡数回填并落盘一次；
     * 已初始化过（包括管理员已手动清零）或有初始化标记则原样返回，数据损坏/读失败绝不回填。
     */
    public Mono<TotalStats> ensureInitialized(Mono<Long> todayTotalMono) {
        return readSnapshot().flatMap(snap -> switch (snap.state()) {
            case OK -> Mono.just(snap.stats());
            case CORRUPTED -> {
                log.warn("累计抽卡统计已损坏，保留原值并禁止自动回填");
                yield Mono.just(TotalStats.corruptedStats());
            }
            case FAILED -> Mono.just(TotalStats.readFailedStats());
            case ABSENT -> snap.cmExists() || hasInitMarker(snap.cm())
                ? Mono.just(new TotalStats(0L, ""))
                : todayTotalMono.flatMap(today -> writeInitial(Math.max(0L, today), 0));
        });
    }

    /** 用户每完成一次有效抽卡（未被每日限额拦截）+1；首次初始化时自动带上今日此前已抽基数。 */
    public Mono<Long> incrementTotal(Mono<Long> todayTotalMono) {
        return todayTotalMono
            .flatMap(today -> updateCount(current -> current.totalDrawCount() + 1,
                Math.max(0L, today - 1L), false, 0))
            .map(TotalStats::totalDrawCount);
    }

    /** 管理员在后台单独清零「累计抽卡次数」；不影响每日已用次数，也不影响用户本地存档。 */
    public Mono<Long> resetTotal() {
        return updateCount(current -> 0L, 0L, true, 0)
            .map(TotalStats::totalDrawCount);
    }

    @FunctionalInterface
    private interface CounterOp {
        long apply(TotalStats current);
    }

    private Mono<StatsSnapshot> readSnapshot() {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .map(CardFlipStatsStore::parse)
            .switchIfEmpty(Mono.just(StatsSnapshot.absent(null, false)))
            .onErrorResume(e -> {
                log.warn("读取累计抽卡统计失败，按未知处理（不回填、不显示 0）: {}", e.toString());
                return Mono.just(StatsSnapshot.failed());
            });
    }

    private static StatsSnapshot parse(ConfigMap cm) {
        if (cm == null) {
            return StatsSnapshot.absent(null, false);
        }
        Map<String, String> data = cm.getData();
        String raw = data == null ? null : data.get(DATA_KEY);
        if (raw == null || raw.isBlank()) {
            log.warn("累计抽卡统计 ConfigMap 存在但 stats key 缺失，按损坏处理并禁止自动回填");
            return StatsSnapshot.corrupted(cm);
        }
        try {
            Object value = MAPPER.readValue(raw, Object.class);
            if (!(value instanceof Map<?, ?> m)) {
                throw new IllegalArgumentException("stats payload is not an object");
            }
            Object n = m.get("totalDrawCount");
            if (n == null) {
                throw new IllegalArgumentException("totalDrawCount is missing");
            }
            long count = n instanceof Number num ? num.longValue() : Long.parseLong(String.valueOf(n).trim());
            if (count < 0L) {
                throw new IllegalArgumentException("totalDrawCount is negative");
            }
            Object ts = m.get("updatedAt");
            return new StatsSnapshot(State.OK, cm, new TotalStats(count, ts == null ? "" : ts.toString()), true);
        } catch (Exception e) {
            log.warn("累计抽卡统计解析失败，保留原始 ConfigMap 并禁止自动回填: {}", e.toString());
            return StatsSnapshot.corrupted(cm);
        }
    }

    private static boolean hasInitMarker(ConfigMap cm) {
        return cm != null && cm.getData() != null
            && cm.getData().get(INITIALIZED_MARKER) != null
            && !cm.getData().get(INITIALIZED_MARKER).isBlank();
    }

    private Mono<TotalStats> writeInitial(long initialValue, int attempt) {
        return readSnapshot().flatMap(snap -> switch (snap.state()) {
            case OK -> Mono.just(snap.stats());
            case CORRUPTED -> {
                log.warn("累计抽卡统计在初始化前已损坏，保留原值并禁止回填");
                yield Mono.just(TotalStats.corruptedStats());
            }
            case FAILED -> Mono.just(TotalStats.readFailedStats());
            case ABSENT -> {
                if (snap.cmExists() || hasInitMarker(snap.cm())) {
                    yield Mono.just(new TotalStats(0L, ""));
                }
                ConfigMap fresh = new ConfigMap();
                Metadata meta = new Metadata();
                meta.setName(CONFIG_MAP_NAME);
                fresh.setMetadata(meta);
                fresh.setData(new HashMap<>());
                yield saveCount(fresh, initialValue, true);
            }
        }).onErrorResume(e -> isOptimisticConflict(e) && attempt < MAX_ATTEMPTS
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1))).then(writeInitial(initialValue, attempt + 1))
            : Mono.error(e));
    }

    private Mono<TotalStats> saveCount(ConfigMap cm, long value, boolean markInitialized) {
        String ts = OffsetDateTime.now(ZoneId.of(ZONE)).toString();
        Map<String, String> data = cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("totalDrawCount", Math.max(0L, value));
        payload.put("updatedAt", ts);
        try {
            data.put(DATA_KEY, MAPPER.writeValueAsString(payload));
            if (markInitialized) {
                data.putIfAbsent(INITIALIZED_MARKER, ts);
            }
        } catch (Exception e) {
            return Mono.error(e);
        }
        cm.setData(data);
        boolean isNew = cm.getMetadata() == null || cm.getMetadata().getName() == null
            || cm.getMetadata().getVersion() == null;
        if (isNew) {
            Metadata meta = new Metadata();
            meta.setName(CONFIG_MAP_NAME);
            cm.setMetadata(meta);
        }
        Mono<ConfigMap> write = isNew ? client.create(cm) : client.update(cm);
        return write.map(saved -> new TotalStats(Math.max(0L, value), ts));
    }

    private Mono<TotalStats> updateCount(CounterOp op, long initBase, boolean allowCorruptedRepair, int attempt) {
        return readSnapshot().flatMap(snap -> switch (snap.state()) {
            case OK -> saveCount(snap.cm(), Math.max(0L, op.apply(snap.stats())), true);
            case ABSENT -> {
                ConfigMap cm = snap.cm();
                if (cm == null) {
                    cm = new ConfigMap();
                    Metadata meta = new Metadata();
                    meta.setName(CONFIG_MAP_NAME);
                    cm.setMetadata(meta);
                    cm.setData(new HashMap<>());
                }
                yield saveCount(cm, Math.max(0L, op.apply(new TotalStats(initBase, ""))), true);
            }
            case CORRUPTED -> {
                if (!allowCorruptedRepair) {
                    log.warn("累计抽卡统计已损坏，累加请求中止并保留原值，需人工核查后由管理员在后台清零");
                    yield Mono.error(new IllegalStateException("累计抽卡统计数据损坏，已保留原值"));
                }
                log.warn("管理员显式清零损坏的累计抽卡统计 ConfigMap: {}", CONFIG_MAP_NAME);
                yield saveCount(snap.cm(), 0L, true);
            }
            case FAILED -> Mono.error(new IllegalStateException("累计抽卡统计读取失败，拒绝写入"));
        }).onErrorResume(e -> isOptimisticConflict(e) && attempt < MAX_ATTEMPTS
            ? Mono.delay(Duration.ofMillis(50L * (attempt + 1)))
                .then(updateCount(op, initBase, allowCorruptedRepair, attempt + 1))
            : Mono.error(e));
    }

    /** 仅乐观锁冲突（resourceVersion / 409）才重试；其它错误直接上抛，避免写成功响应失败时重复 +1。 */
    static boolean isOptimisticConflict(Throwable e) {
        for (Throwable cur = e; cur != null; cur = cur.getCause()) {
            if (cur instanceof OptimisticLockingFailureException) {
                return true;
            }
            if (cur instanceof ResponseStatusException rse && rse.getStatusCode().value() == 409) {
                return true;
            }
            String name = cur.getClass().getSimpleName().toLowerCase(Locale.ROOT);
            if (name.contains("conflict") || name.contains("optimisticlocking")) {
                return true;
            }
            String msg = cur.getMessage();
            if (msg != null) {
                String lower = msg.toLowerCase(Locale.ROOT);
                if (lower.contains("conflict") || lower.contains("resourceversion") || lower.contains("409")) {
                    return true;
                }
            }
        }
        return false;
    }
}
