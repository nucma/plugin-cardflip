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
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
 *
 * <p>当日额度计数（{@code q|}）、去重集合（{@code dedup|}）与明细列表分离保存，
 * 明细截断或身份淘汰后仍不会重抽已抽卡或重置额度（HALO-118）；升级时把旧
 * {@code acct-<hash>-<ip8>} 键迁移到 {@code acct-<hash>} 键（HALO-292）；
 * 单条损坏记录隔离告警并由后台修复入口清理，仅当前身份的额度/去重/幂等键损坏时 fail-closed（HALO-294）。</p>
 */
@Component
public class CardFlipDrawStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-records";
    public static final String DRAW_KEY = "draw";
    private static final int SHARD_RETENTION_DAYS = 7;
    private static final int MAX_DRAWS_PER_IDENTITY = 5000;
    private static final int MAX_KEYS_PER_SHARD = 20000;
    private static final int MAX_IDENTITIES_PER_SHARD = 6000;
    private static final int MAX_DEDUP_IDS = 20000;
    private static final Pattern LEGACY_ACCOUNT_PATTERN =
        Pattern.compile("^acct-([0-9a-f]{32})-[0-9a-f]{8}$");
    private static final long NONCE_TTL_MS = 5L * 60L * 1000L;
    private static final int MAX_RETRY = 5;
    private static final DateTimeFormatter SHARD_DATE = DateTimeFormatter.ofPattern("yyyyMMdd");

    private static final Logger log = LoggerFactory.getLogger(CardFlipDrawStore.class);

    private final ReactiveExtensionClient client;
    private volatile long lastShardCleanupAt = 0L;
    /** 身份数上限（可测注入点，默认 6000）。 */
    int maxIdentitiesPerShard = MAX_IDENTITIES_PER_SHARD;

    public CardFlipDrawStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /** 单次写入结果；quotaExhausted / duplicate / duplicateRequest 时不会落盘。 */
    public record DrawResult(List<String> drawn, int usedToday, boolean quotaExhausted,
                             boolean duplicate, boolean duplicateRequest) {
        public DrawResult(List<String> drawn, boolean quotaExhausted, boolean duplicate,
                          boolean duplicateRequest) {
            this(drawn, drawn.size(), quotaExhausted, duplicate, duplicateRequest);
        }

        public DrawResult(List<String> drawn, boolean quotaExhausted, boolean duplicate) {
            this(drawn, drawn.size(), quotaExhausted, duplicate, false);
        }

        public static DrawResult empty() {
            return new DrawResult(List.of(), 0, false, false, false);
        }
    }

    /** 本次读取对应的分片实体（分片不存在时为 null）、有效当日数据、隔离损坏条目与是否发生身份键迁移。 */
    private record ShardSnapshot(ConfigMap cm, Map<String, String> data,
                                 Map<String, String> quarantined, boolean migrated) {
        ShardSnapshot(ConfigMap cm, Map<String, String> data) {
            this(cm, data, Map.of(), false);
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

    private static String todayPrefix() {
        return "v2|" + today() + "|";
    }

    private static String keyOf(String identity) {
        return todayPrefix() + identity;
    }

    private static String dedupPrefix() {
        return todayPrefix() + "dedup|";
    }

    private static String dedupKeyOf(String identity) {
        return dedupPrefix() + identity;
    }

    private static String quotaPrefix() {
        return todayPrefix() + "q|";
    }

    private static String quotaKeyOf(String identity) {
        return quotaPrefix() + identity;
    }

    private static String noncePrefix() {
        return todayPrefix() + "nonce|";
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
        return key != null && key.startsWith(todayPrefix());
    }

    private static boolean isDetailKey(String key) {
        return isCurrentKey(key) && !key.startsWith(noncePrefix())
            && !key.startsWith(dedupPrefix()) && !key.startsWith(quotaPrefix());
    }

    /** 今日全站已记录抽卡总条数（供后台统计页辅助展示；与累计计数分开）。
     *  按身份取 max(独立额度键, 明细条数) 后求和，明细截断时不低报、也不重复计数（HALO-328）。 */
    public Mono<Integer> todayDrawTotal() {
        return loadShard().map(snap -> {
            Map<String, Integer> perIdentity = new HashMap<>();
            for (var entry : snap.data().entrySet()) {
                String key = entry.getKey();
                if (!isCurrentKey(key)) {
                    continue;
                }
                String identity;
                int count;
                if (key.startsWith(quotaPrefix())) {
                    identity = key.substring(quotaPrefix().length());
                    count = parseQuota(entry.getValue(), key);
                } else if (isDetailKey(key)) {
                    identity = key.substring(todayPrefix().length());
                    count = parseList(entry.getValue(), key).size();
                } else {
                    continue;
                }
                perIdentity.merge(identity, count, Math::max);
            }
            long total = 0L;
            for (int count : perIdentity.values()) {
                total += count;
            }
            return (int) Math.min(Integer.MAX_VALUE, total);
        });
    }

    /** 读取某 identity 当天已抽卡片 id 列表。本人损坏条目 fail-closed，不按空返回（HALO-328）。 */
    public Mono<List<String>> drawnToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(List.of());
        }
        final String key = keyOf(identity);
        return loadShard(protectedKeysOf(identity)).map(snap -> {
            usedToday(snap.data(), identity); // 本人额度与明细冲突时明确报错，不回满剩余
            return parseList(snap.data().get(key), key);
        });
    }

    /** 当日已用额度：独立额度键优先，兼容旧明细计数，明细截断/淘汰不重置额度；本人额度损坏不回满。 */
    public Mono<Integer> usedToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(0);
        }
        return loadShard(protectedKeysOf(identity)).map(snap -> usedToday(snap.data(), identity));
    }

    private static Set<String> protectedKeysOf(String identity) {
        return Set.of(keyOf(identity), dedupKeyOf(identity), quotaKeyOf(identity));
    }

    private static int usedToday(Map<String, String> data, String identity) {
        String quotaKey = quotaKeyOf(identity);
        String quotaRaw = data.get(quotaKey);
        int quota = quotaRaw == null ? 0 : parseQuota(quotaRaw, quotaKey);
        String key = keyOf(identity);
        int detail = parseList(data.get(key), key).size();
        if (quotaRaw != null && quota < detail) {
            log.error("[cardflip] 本人额度小于明细条数，疑似损坏，拒绝按明细回满 key={}: quota={}, detail={}",
                quotaKey, quota, detail);
            throw new IllegalStateException("抽卡额度数据损坏，请人工检查 " + CONFIG_MAP_NAME);
        }
        return Math.max(quota, detail);
    }

    private static int parseQuota(String raw, String key) {
        if (raw == null) {
            return 0;
        }
        try {
            String trimmed = raw.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("quota is blank");
            }
            int value = Integer.parseInt(trimmed);
            if (value < 0) {
                throw new IllegalArgumentException("quota is negative");
            }
            return value;
        } catch (Exception e) {
            log.error("[cardflip] 抽卡额度计数损坏，已拒绝按空覆盖 key={}: {}", key, e.toString());
            throw new IllegalStateException("抽卡额度数据损坏，请人工检查 " + CONFIG_MAP_NAME, e);
        }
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
        final String dedupKey = dedupKeyOf(identity);
        final String quotaKey = quotaKeyOf(identity);
        final String nonceKey = nonce == null || nonce.isBlank() ? null : nonceKeyOf(identity, nonce.trim());
        Set<String> protectedKeys = new HashSet<>();
        protectedKeys.add(key);
        protectedKeys.add(dedupKey);
        protectedKeys.add(quotaKey);
        if (nonceKey != null) {
            protectedKeys.add(nonceKey);
        }
        return loadShard(protectedKeys).flatMap(snap -> {
            Map<String, String> data = new HashMap<>(snap.data());
            purgeExpiredNonces(data);
            List<String> existing = parseList(data.get(key), key);
            List<String> dedup = parseList(data.get(dedupKey), dedupKey);
            // 兼容升级前只有明细没有独立去重集合的存量数据
            if (dedup.isEmpty() && !existing.isEmpty()) {
                dedup = new ArrayList<>(existing);
            }
            int used = usedToday(data, identity);
            if (nonceKey != null) {
                String claimedAt = data.get(nonceKey);
                if (claimedAt != null && isFreshNonce(claimedAt)) {
                    return persistMigrationIfNeeded(snap, data,
                        new DrawResult(existing, used, false, false, true));
                }
            }
            if (dailyDrawLimit > 0 && used >= dailyDrawLimit) {
                return persistMigrationIfNeeded(snap, data,
                    new DrawResult(existing, used, true, false, false));
            }
            // 去重独立于明细：明细截断或按活动淘汰后仍不能重抽已抽卡（HALO-118）
            if (!allowDuplicates && (existing.contains(cardId) || dedup.contains(cardId))) {
                return persistMigrationIfNeeded(snap, data,
                    new DrawResult(existing, used, false, true, false));
            }
            // 容量护栏：单人条数、单分片 key 数与身份数达上限时保守拒绝新身份，
            // 绝不淘汰旧身份的 q/dedup/明细，避免 ConfigMap 无限增长或额度被重置（HALO-118）
            Set<String> activeIdentities = activeIdentities(data);
            if (used >= MAX_DRAWS_PER_IDENTITY
                || data.size() + snap.quarantined().size() >= MAX_KEYS_PER_SHARD
                || (activeIdentities.size() >= maxIdentitiesPerShard
                    && !activeIdentities.contains(identity))) {
                return persistMigrationIfNeeded(snap, data,
                    new DrawResult(existing, used, true, false, false));
            }
            List<String> updated = new ArrayList<>(existing);
            updated.add(cardId);
            if (!dedup.contains(cardId) && dedup.size() < MAX_DEDUP_IDS) {
                dedup.add(cardId);
            }
            try {
                data.put(key, MAPPER.writeValueAsString(updated));
                data.put(dedupKey, MAPPER.writeValueAsString(dedup));
                data.put(quotaKey, String.valueOf(used + 1));
                if (nonceKey != null) {
                    data.put(nonceKey, String.valueOf(System.currentTimeMillis()));
                }
            } catch (Exception e) {
                return Mono.error(e);
            }
            return saveShard(snap.cm(), snap.quarantined(), data)
                .then(Mono.defer(this::cleanupOldShardsSafely))
                .thenReturn(new DrawResult(updated, used + 1, false, false, false));
        }).onErrorResume(e -> retryable(attempt, e)
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                .then(recordWithRetry(identity, cardId, nonce, dailyDrawLimit, allowDuplicates, attempt + 1))
            : Mono.error(e));
    }

    /** 当日分片内活跃身份集合（去重 q|/dedup|/明细，排除 nonce|）。 */
    private static Set<String> activeIdentities(Map<String, String> data) {
        Set<String> identities = new HashSet<>();
        for (String key : data.keySet()) {
            if (!isCurrentKey(key) || key.startsWith(noncePrefix())) {
                continue;
            }
            String suffix = key.substring(todayPrefix().length());
            if (suffix.startsWith("q|")) {
                identities.add(suffix.substring(2));
            } else if (suffix.startsWith("dedup|")) {
                identities.add(suffix.substring(6));
            } else {
                identities.add(suffix);
            }
        }
        return identities;
    }

    /** 身份键迁移只需落盘一次；即使本次抽卡被去重/额度拒绝也持久化迁移结果。 */
    private Mono<DrawResult> persistMigrationIfNeeded(ShardSnapshot snap,
                                                      Map<String, String> data, DrawResult result) {
        return snap.migrated()
            ? saveShard(snap.cm(), snap.quarantined(), data).thenReturn(result)
            : Mono.just(result);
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
     * 升级时迁移旧 acct+IP 身份键；单条损坏隔离告警，仅当前身份的额度/去重/幂等键损坏时 fail-closed。
     */
    private Mono<ShardSnapshot> loadShard() {
        return loadShard(Set.of());
    }

    private Mono<ShardSnapshot> loadShard(Set<String> protectedKeys) {
        return client.fetch(ConfigMap.class, shardName())
            .map(cm -> new ShardSnapshot(cm, toDataMap(cm)))
            .switchIfEmpty(Mono.defer(() -> client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
                .map(legacy -> new ShardSnapshot(null, toDataMap(legacy)))
                .defaultIfEmpty(new ShardSnapshot(null, new HashMap<>()))))
            .map(snap -> {
                Map<String, String> data = new HashMap<>(snap.data());
                Map<String, String> quarantined = new HashMap<>();
                boolean migrated = migrateLegacyAccountKeys(data, quarantined, protectedKeys);
                ShardSnapshot validated = validateCurrentData(data, protectedKeys, snap.cm(), quarantined);
                return new ShardSnapshot(validated.cm(), validated.data(),
                    validated.quarantined(), migrated || validated.migrated());
            });
    }

    /**
     * HALO-292 / HALO-327：把 1.2.4 及以前的 acct-&lt;hash&gt;-&lt;ip8&gt; 当日明细/去重/额度并入 acct-&lt;hash&gt;。
     * 新旧键并存时按额度取 max、明细与去重取并集；非法值走同一损坏隔离通道，绝不绕过隔离抛错停抽。
     */
    static boolean migrateLegacyAccountKeys(Map<String, String> data,
                                            Map<String, String> quarantined,
                                            Set<String> protectedKeys) {
        boolean migrated = false;
        for (String key : new ArrayList<>(data.keySet())) {
            if (!isCurrentKey(key)) {
                continue;
            }
            String withoutPrefix = key.substring(todayPrefix().length());
            String kind;
            String identity;
            if (key.startsWith(quotaPrefix())) {
                kind = "q|";
                identity = withoutPrefix.substring("q|".length());
            } else if (key.startsWith(dedupPrefix())) {
                kind = "dedup|";
                identity = withoutPrefix.substring("dedup|".length());
            } else if (key.startsWith(noncePrefix())) {
                // nonce 为短时一次性凭证，不跨身份键迁移
                continue;
            } else {
                kind = "";
                identity = withoutPrefix;
            }
            Matcher matcher = LEGACY_ACCOUNT_PATTERN.matcher(identity);
            if (!matcher.matches()) {
                continue;
            }
            String targetIdentity = "acct-" + matcher.group(1);
            String targetKey = todayPrefix() + kind + targetIdentity;
            String oldValue = data.get(key);
            try {
                parseCurrentValue(key, oldValue);
            } catch (Exception e) {
                quarantineOrThrow(key, oldValue, protectedKeys, quarantined, e);
                continue;
            }
            String currentValue = data.get(targetKey);
            if (currentValue != null) {
                try {
                    parseCurrentValue(targetKey, currentValue);
                } catch (Exception e) {
                    quarantineOrThrow(targetKey, currentValue, protectedKeys, quarantined, e);
                    currentValue = null;
                }
            }
            String merged;
            if (currentValue == null || currentValue.isBlank()) {
                merged = oldValue;
            } else if ("q|".equals(kind)) {
                merged = String.valueOf(Math.max(
                    parseQuota(currentValue, targetKey), parseQuota(oldValue, key)));
            } else {
                var set = new LinkedHashSet<>(parseList(currentValue, targetKey));
                set.addAll(parseList(oldValue, key));
                merged = writeJson(new ArrayList<>(set));
            }
            data.remove(key);
            data.put(targetKey, merged);
            migrated = true;
        }
        return migrated;
    }

    /** 校验当日键：非当前身份的损坏条目隔离保留；protectedKeys 中的损坏条目 fail-closed。 */
    private static ShardSnapshot validateCurrentData(Map<String, String> data,
                                                     Set<String> protectedKeys, ConfigMap cm,
                                                     Map<String, String> quarantined) {
        for (var entry : new ArrayList<>(data.entrySet())) {
            String key = entry.getKey();
            if (!isCurrentKey(key)) {
                continue;
            }
            try {
                parseCurrentValue(key, entry.getValue());
            } catch (Exception e) {
                quarantineOrThrow(key, entry.getValue(), protectedKeys, quarantined, e);
            }
        }
        quarantined.keySet().forEach(data::remove);
        return new ShardSnapshot(cm, data, quarantined, false);
    }

    private static void quarantineOrThrow(String key, String raw, Set<String> protectedKeys,
                                          Map<String, String> quarantined, Exception cause) {
        if (protectedKeys.contains(key)) {
            log.error("[cardflip] 当前身份的关键抽卡数据损坏，fail-closed 拒绝操作 key={}: {}",
                key, cause.toString());
            throw new IllegalStateException("抽卡数据损坏，请人工检查 " + CONFIG_MAP_NAME, cause);
        }
        log.error("[cardflip] 隔离单条损坏抽卡数据（不影响其他用户，可在后台清理）key={}: {}",
            key, cause.toString());
        quarantined.put(key, raw);
    }

    private static void parseCurrentValue(String key, String raw) {
        if (key.startsWith(noncePrefix())) {
            parseNonceTimestamp(raw);
        } else if (key.startsWith(quotaPrefix())) {
            // 额度键存在但值为空/空白视为损坏，绝不当作 0 让本人剩余回满
            parseQuota(raw == null ? "" : raw, key);
        } else {
            parseList(raw, key);
        }
    }

    private static List<String> findCorruptKeys(Map<String, String> data) {
        List<String> bad = new ArrayList<>();
        for (var entry : data.entrySet()) {
            String key = entry.getKey();
            if (!isCurrentKey(key)) {
                continue;
            }
            try {
                parseCurrentValue(key, entry.getValue());
            } catch (Exception e) {
                bad.add(key);
            }
        }
        return bad;
    }

    /** 后台自助修复通道：删除当日损坏条目，保留正常记录，返回清理条数。 */
    public Mono<Integer> repairCorruptedRecords() {
        return repairWithRetry(0);
    }

    private Mono<Integer> repairWithRetry(int attempt) {
        return client.fetch(ConfigMap.class, shardName())
            .switchIfEmpty(Mono.defer(() -> client.fetch(ConfigMap.class, CONFIG_MAP_NAME)))
            .flatMap(cm -> {
                Map<String, String> data = toDataMap(cm);
                List<String> bad = findCorruptKeys(data);
                if (bad.isEmpty()) {
                    return Mono.just(0);
                }
                for (String key : bad) {
                    data.remove(key);
                    log.warn("[cardflip] 后台清理损坏抽卡记录条目 key={}", key);
                }
                boolean legacy = cm.getMetadata() != null
                    && CONFIG_MAP_NAME.equals(cm.getMetadata().getName());
                return saveShard(legacy ? null : cm, Map.of(), data).thenReturn(bad.size());
            })
            .defaultIfEmpty(0)
            .onErrorResume(e -> retryable(attempt, e)
                ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                    .then(repairWithRetry(attempt + 1))
                : Mono.error(e));
    }

    private static Map<String, String> toDataMap(ConfigMap cm) {
        return cm.getData() == null ? new HashMap<>() : new HashMap<>(cm.getData());
    }

    private static String writeJson(List<String> list) {
        try {
            return MAPPER.writeValueAsString(list);
        } catch (Exception e) {
            throw new IllegalStateException("抽卡记录序列化失败", e);
        }
    }

    /** 只写入本次 fetch 的分片实体（update）或在分片缺失时创建（create），绝不覆盖其它实体快照。 */
    private Mono<ConfigMap> saveShard(ConfigMap existing, Map<String, String> quarantined,
                                      Map<String, String> data) {
        Map<String, String> merged = new HashMap<>(quarantined);
        merged.putAll(data);
        merged.keySet().removeIf(k -> !isCurrentKey(k));
        if (existing != null) {
            existing.setData(merged);
            return client.update(existing);
        }
        var cm = new ConfigMap();
        var metadata = new Metadata();
        metadata.setName(shardName());
        cm.setMetadata(metadata);
        cm.setData(merged);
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
