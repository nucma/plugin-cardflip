package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 抽卡记录存储：把「身份 → 当天已抽卡」与幂等 nonce 写到按日分片的 ConfigMap。
 *
 * <p>每天一个独立 ConfigMap {@code cardflip-draw-records-YYYYMMDD}，避免单 CM 无限增长；
 * 首次切换当天自动兼容并继承旧 {@code cardflip-draw-records} 中的当日记录，不重置任何人额度；
 * 过期分片按保留期清理。身份由服务端 IP（及可选登录账号）归一并哈希生成，不接受客户端自报 device。</p>
 *
 * <p>写入只针对单次 fetch 到的同一个分片实体做增量合并再 update（或分片缺失时 create），
 * 绝不把旧快照整表覆盖回去；解析失败与读失败一律抛错而非按空处理，避免一次瞬时错误清空当天记录。
 * 仅乐观锁/并发创建冲突重试，其它错误不重试以免写成功但响应失败时重复记账（HALO-238）。</p>
 */
@Component
public class CardFlipDrawStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-records";
    public static final String DRAW_KEY = "draw";
    private static final int SHARD_RETENTION_DAYS = 7;
    private static final int MAX_DRAWS_PER_IDENTITY = 5000;
    private static final int MAX_KEYS_PER_SHARD = 20000;
    private static final long NONCE_TTL_MS = 5L * 60L * 1000L;
    private static final int MAX_RETRY = 5;
    private static final DateTimeFormatter SHARD_DATE = DateTimeFormatter.ofPattern("yyyyMMdd");

    private static final Logger log = LoggerFactory.getLogger(CardFlipDrawStore.class);

    private final ReactiveExtensionClient client;
    private volatile long lastShardCleanupAt = 0L;

    public CardFlipDrawStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /** 单次写入结果；quotaExhausted / duplicate / duplicateRequest 时不会落盘。 */
    public record DrawResult(List<String> drawn, boolean quotaExhausted, boolean duplicate,
                             boolean duplicateRequest) {
        public DrawResult(List<String> drawn, boolean quotaExhausted, boolean duplicate) {
            this(drawn, quotaExhausted, duplicate, false);
        }

        public static DrawResult empty() {
            return new DrawResult(List.of(), false, false, false);
        }
    }

    /** 本次读取对应的分片实体（分片不存在时为 null）与其当日数据副本。 */
    private record ShardSnapshot(ConfigMap cm, Map<String, String> data) {
    }

    private static String today() {
        return LocalDate.now(ZoneId.of("Asia/Shanghai")).toString();
    }

    private static String shardName() {
        return CONFIG_MAP_NAME + "-" + LocalDate.now(ZoneId.of("Asia/Shanghai")).format(SHARD_DATE);
    }

    private static boolean isShardName(String name) {
        if (name == null || !name.startsWith(CONFIG_MAP_NAME + "-")) {
            return false;
        }
        String suffix = name.substring(CONFIG_MAP_NAME.length() + 1);
        if (suffix.length() != 8) {
            return false;
        }
        try {
            LocalDate.parse(suffix, SHARD_DATE);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static String keyOf(String identity) {
        return "v2|" + today() + "|" + identity;
    }

    private static String noncePrefix() {
        return "v2|" + today() + "|nonce|";
    }

    private static String nonceKeyOf(String identity, String nonce) {
        return noncePrefix() + shortHash(identity + "|" + nonce);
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
            return Integer.toHexString(input.hashCode());
        }
    }

    private static boolean isCurrentKey(String key) {
        return key != null && key.startsWith("v2|" + today() + "|");
    }

    /** 今日全站已记录抽卡总条数（供后台统计页辅助展示；与累计计数分开）。 */
    public Mono<Integer> todayDrawTotal() {
        String prefix = "v2|" + today() + "|";
        return loadShard().map(snap -> {
            int sum = 0;
            for (var entry : snap.data().entrySet()) {
                String key = entry.getKey();
                if (key == null || !key.startsWith(prefix) || key.startsWith(noncePrefix())) {
                    continue;
                }
                sum += parseList(entry.getValue(), key).size();
            }
            return sum;
        });
    }

    /** 读取某 identity 当天已抽卡片 id 列表。读失败或解析失败不吞错，避免把额度误判为 0。 */
    public Mono<List<String>> drawnToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(List.of());
        }
        final String key = keyOf(identity);
        return loadShard().map(snap -> parseList(snap.data().get(key), key));
    }

    /**
     * 原子读-改-写记录一次抽卡；乐观锁冲突时重新读取并重算。
     * 每日额度、不允许重复与 nonce 幂等均由服务端在同一快照内校验。
     */
    public Mono<DrawResult> recordDraw(String identity, String cardId, String nonce,
                                       int dailyDrawLimit, boolean allowDuplicates) {
        return recordWithRetry(identity, cardId, nonce, dailyDrawLimit, allowDuplicates, 0);
    }

    /** 兼容旧调用（不含 nonce）。 */
    public Mono<DrawResult> recordDraw(String identity, String cardId,
                                       int dailyDrawLimit, boolean allowDuplicates) {
        return recordDraw(identity, cardId, "", dailyDrawLimit, allowDuplicates);
    }

    private Mono<DrawResult> recordWithRetry(String identity, String cardId, String nonce,
                                             int dailyDrawLimit, boolean allowDuplicates,
                                             int attempt) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(DrawResult.empty());
        }
        final String key = keyOf(identity);
        final String nonceKey = nonce == null || nonce.isBlank() ? null : nonceKeyOf(identity, nonce.trim());
        return loadShard().flatMap(snap -> {
            Map<String, String> data = new HashMap<>(snap.data());
            purgeExpiredNonces(data);
            List<String> existing = parseList(data.get(key), key);
            if (nonceKey != null) {
                String claimedAt = data.get(nonceKey);
                if (claimedAt != null && isFreshNonce(claimedAt)) {
                    return Mono.just(new DrawResult(existing, false, false, true));
                }
            }
            if (dailyDrawLimit > 0 && existing.size() >= dailyDrawLimit) {
                return Mono.just(new DrawResult(existing, true, false, false));
            }
            if (!allowDuplicates && existing.contains(cardId)) {
                return Mono.just(new DrawResult(existing, false, true, false));
            }
            // 容量护栏：单人条数与单分片 key 数达上限时保守拒绝，避免 ConfigMap 无限增长
            if (existing.size() >= MAX_DRAWS_PER_IDENTITY || data.size() >= MAX_KEYS_PER_SHARD) {
                return Mono.just(new DrawResult(existing, true, false, false));
            }
            List<String> updated = new ArrayList<>(existing);
            updated.add(cardId);
            try {
                data.put(key, MAPPER.writeValueAsString(updated));
                if (nonceKey != null) {
                    data.put(nonceKey, String.valueOf(System.currentTimeMillis()));
                }
            } catch (Exception e) {
                return Mono.error(e);
            }
            data.keySet().removeIf(k -> !isCurrentKey(k));
            return saveShard(snap.cm(), data)
                .then(Mono.defer(this::cleanupOldShardsSafely))
                .thenReturn(new DrawResult(updated, false, false, false));
        }).onErrorResume(e -> retryable(attempt, e)
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                .then(recordWithRetry(identity, cardId, nonce, dailyDrawLimit, allowDuplicates, attempt + 1))
            : Mono.error(e));
    }

    private static boolean isFreshNonce(String claimedAt) {
        long ts = parseNonceTimestamp(claimedAt);
        return System.currentTimeMillis() - ts < NONCE_TTL_MS;
    }

    /** nonce 时间戳损坏时同样抛错，绝不按过期清除再整表覆盖。 */
    private static long parseNonceTimestamp(String claimedAt) {
        try {
            return Long.parseLong(String.valueOf(claimedAt).trim());
        } catch (Exception e) {
            log.error("[cardflip] nonce 时间戳损坏，已拒绝覆盖: {}", claimedAt, e);
            throw new IllegalStateException("抽卡 nonce 数据损坏，请人工检查 " + CONFIG_MAP_NAME, e);
        }
    }

    private static void purgeExpiredNonces(Map<String, String> data) {
        for (var entry : data.entrySet()) {
            String key = entry.getKey();
            if (key != null && key.startsWith(noncePrefix()) && !isFreshNonce(String.valueOf(entry.getValue()))) {
                entry.setValue(null);
            }
        }
        data.entrySet().removeIf(entry -> entry.getKey() != null
            && entry.getKey().startsWith(noncePrefix()) && entry.getValue() == null);
    }

    /** 仅解析失败抛错（绝不按空列表覆盖原记录）；null/空白视为尚无记录。 */
    private static List<String> parseList(String raw, String key) {
        if (raw == null || raw.isBlank()) {
            return new ArrayList<>();
        }
        try {
            List<String> list = MAPPER.readValue(raw,
                MAPPER.getTypeFactory().constructCollectionType(List.class, String.class));
            return list == null ? new ArrayList<>() : new ArrayList<>(list);
        } catch (Exception e) {
            log.error("[cardflip] 抽卡记录解析失败，已拒绝按空覆盖 key={}: {}", key, e.toString());
            throw new IllegalStateException("抽卡记录数据损坏，请人工检查 " + CONFIG_MAP_NAME, e);
        }
    }

    /**
     * 优先读当日分片；分片尚不存在时继承旧单 CM 中的当日数据，保证切换当天额度不丢失。
     * 对当日全部键值先做完整性校验，任何解析失败直接向上传播，绝不按空表继续。
     */
    private Mono<ShardSnapshot> loadShard() {
        return client.fetch(ConfigMap.class, shardName())
            .map(cm -> new ShardSnapshot(cm, toDataMap(cm)))
            .switchIfEmpty(Mono.defer(() -> client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
                .map(legacy -> new ShardSnapshot(null, toDataMap(legacy)))
                .defaultIfEmpty(new ShardSnapshot(null, new HashMap<>()))))
            .map(snap -> {
                validateCurrentData(snap.data());
                return snap;
            });
    }

    private static void validateCurrentData(Map<String, String> data) {
        String prefix = "v2|" + today() + "|";
        for (var entry : data.entrySet()) {
            String key = entry.getKey();
            if (key == null || !key.startsWith(prefix)) {
                continue;
            }
            if (key.startsWith(noncePrefix())) {
                parseNonceTimestamp(entry.getValue());
            } else {
                parseList(entry.getValue(), key);
            }
        }
    }

    private static Map<String, String> toDataMap(ConfigMap cm) {
        return cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
    }

    /** 只写入本次 fetch 的分片实体（update）或在分片缺失时创建（create），绝不覆盖其它实体快照。 */
    private Mono<ConfigMap> saveShard(ConfigMap existing, Map<String, String> data) {
        if (existing != null) {
            existing.setData(data);
            return client.update(existing);
        }
        var cm = new ConfigMap();
        var metadata = new Metadata();
        metadata.setName(shardName());
        cm.setMetadata(metadata);
        cm.setData(data);
        return client.create(cm);
    }

    /** 只对乐观锁/并发创建冲突重试；写成功但响应失败等其它错误不重试，避免重复记账。 */
    private boolean retryable(int attempt, Throwable e) {
        if (attempt >= MAX_RETRY) {
            log.warn("抽卡记录写入失败: {}", e.toString());
            return false;
        }
        if (!CardFlipStatsStore.isOptimisticConflict(e) && !isCreateConflict(e)) {
            log.warn("抽卡记录写入失败（非冲突错误，不重试）: {}", e.toString());
            return false;
        }
        log.debug("抽卡记录写入冲突重试第 {} 次: {}", attempt + 1, e.toString());
        return true;
    }

    private static boolean isCreateConflict(Throwable error) {
        for (Throwable cur = error; cur != null; cur = cur.getCause()) {
            String msg = cur.getMessage();
            if (msg != null && (msg.contains("AlreadyExists") || msg.contains("already exists"))) {
                return true;
            }
        }
        return false;
    }

    /** 每小时最多一次，清理超过保留期的按日分片，防止历史分片无限累积。 */
    private Mono<Void> cleanupOldShardsSafely() {
        long now = System.currentTimeMillis();
        if (now - lastShardCleanupAt < 60L * 60L * 1000L) {
            return Mono.empty();
        }
        lastShardCleanupAt = now;
        LocalDate cutoff = LocalDate.now(ZoneId.of("Asia/Shanghai")).minusDays(SHARD_RETENTION_DAYS);
        Flux<String> names;
        try {
            names = client.listAllNames(ConfigMap.class, ListOptions.builder().build(), Sort.unsorted());
        } catch (Exception e) {
            return Mono.empty();
        }
        if (names == null) {
            return Mono.empty();
        }
        return names.filter(CardFlipDrawStore::isShardName)
            .filter(name -> isOlderThan(name, cutoff))
            .flatMap(name -> client.fetch(ConfigMap.class, name).flatMap(client::delete))
            .doOnError(e -> log.warn("清理过期抽卡记录分片失败: {}", e.toString()))
            .onErrorResume(e -> Mono.empty())
            .then();
    }

    private static boolean isOlderThan(String shardName, LocalDate cutoff) {
        try {
            LocalDate date = LocalDate.parse(shardName.substring(CONFIG_MAP_NAME.length() + 1), SHARD_DATE);
            return date.isBefore(cutoff);
        } catch (Exception e) {
            return false;
        }
    }
}
