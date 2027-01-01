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
 * 过期分片按保留期清理。身份由服务端 IP（及可选登录账号）归一并哈希生成，不接受客户端自报 device。
 * 读失败时向上传播而不是返回空表；nonce 与抽卡记录在同一快照内乐观锁写入，重启与多实例共享。</p>
 */
@Component
public class CardFlipDrawStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-records";
    public static final String DRAW_KEY = "draw";
    private static final int SHARD_RETENTION_DAYS = 7;
    private static final int MAX_DRAWS_PER_IDENTITY = 5000;
    private static final int MAX_KEYS_PER_SHARD = 20000;
    private static final long NONCE_TTL_MS = 5L * 60L * 1000L;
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
        return readAll().map(all -> {
            int sum = 0;
            for (var entry : all.entrySet()) {
                String key = entry.getKey();
                if (key == null || !key.startsWith(prefix) || key.startsWith(noncePrefix())) {
                    continue;
                }
                sum += parseList(entry.getValue()).size();
            }
            return sum;
        });
    }

    /** 读取某 identity 当天已抽卡片 id 列表。读失败不吞错，避免把额度误判为 0。 */
    public Mono<List<String>> drawnToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(List.of());
        }
        final String key = keyOf(identity);
        return readAll().map(all -> parseList(all.get(key)));
    }

    /**
     * 原子读-改-写记录一次抽卡；冲突时重新读取并重算。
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
        return readAll().flatMap(all -> {
            purgeExpiredNonces(all);
            List<String> existing = parseList(all.get(key));
            if (nonceKey != null) {
                String claimedAt = all.get(nonceKey);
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
            if (existing.size() >= MAX_DRAWS_PER_IDENTITY || all.size() >= MAX_KEYS_PER_SHARD) {
                return Mono.just(new DrawResult(existing, true, false, false));
            }
            List<String> updated = new ArrayList<>(existing);
            updated.add(cardId);
            try {
                all.put(key, MAPPER.writeValueAsString(updated));
                if (nonceKey != null) {
                    all.put(nonceKey, String.valueOf(System.currentTimeMillis()));
                }
            } catch (Exception e) {
                return Mono.error(e);
            }
            return writeAll(all).thenReturn(new DrawResult(updated, false, false, false));
        }).onErrorResume(e -> CardFlipStatsStore.isOptimisticConflict(e) && attempt < 3
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                .then(recordWithRetry(identity, cardId, nonce, dailyDrawLimit, allowDuplicates, attempt + 1))
            : Mono.error(e));
    }

    private static boolean isFreshNonce(String claimedAt) {
        try {
            long ts = Long.parseLong(claimedAt.trim());
            return System.currentTimeMillis() - ts < NONCE_TTL_MS;
        } catch (Exception e) {
            return false;
        }
    }

    private static void purgeExpiredNonces(Map<String, String> all) {
        all.entrySet().removeIf(entry -> entry.getKey() != null
            && entry.getKey().startsWith(noncePrefix()) && !isFreshNonce(String.valueOf(entry.getValue())));
    }

    private static List<String> parseList(String raw) {
        if (raw == null || raw.isBlank()) {
            return new ArrayList<>();
        }
        try {
            List<String> list = MAPPER.readValue(raw,
                MAPPER.getTypeFactory().constructCollectionType(List.class, String.class));
            return list == null ? new ArrayList<>() : new ArrayList<>(list);
        } catch (Exception e) {
            log.warn("解析抽卡记录失败（按空处理）: {}", e.toString());
            return new ArrayList<>();
        }
    }

    /** 优先读当日分片；分片尚不存在时继承旧单 CM 中的当日数据，保证切换当天额度不丢失。 */
    private Mono<Map<String, String>> readAll() {
        return client.fetch(ConfigMap.class, shardName())
            .flatMap(cm -> Mono.just(toDataMap(cm)))
            .switchIfEmpty(Mono.defer(() -> client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
                .map(CardFlipDrawStore::toDataMap)
                .defaultIfEmpty(new HashMap<>())))
            .map(all -> {
                all.keySet().removeIf(key -> !isCurrentKey(key));
                return all;
            });
    }

    private static Map<String, String> toDataMap(ConfigMap cm) {
        return cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
    }

    private Mono<Void> writeAll(Map<String, String> data) {
        data.keySet().removeIf(key -> !isCurrentKey(key));
        return client.fetch(ConfigMap.class, shardName())
            .flatMap(existing -> {
                existing.setData(data);
                return client.update(existing);
            })
            .switchIfEmpty(Mono.defer(() -> {
                var cm = new ConfigMap();
                var metadata = new Metadata();
                metadata.setName(shardName());
                cm.setMetadata(metadata);
                cm.setData(data);
                return client.create(cm);
            }))
            .then(Mono.defer(this::cleanupOldShardsSafely));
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
