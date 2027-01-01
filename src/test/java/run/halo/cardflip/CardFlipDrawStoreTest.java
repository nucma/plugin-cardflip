package run.halo.cardflip;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.cardflip.CardFlipDrawStore.DrawResult;

/** 按日分片、旧数据继承与持久化 nonce 去重（HALO-147 / HALO-180）。 */
class CardFlipDrawStoreTest {

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final Map<String, ConfigMap> maps = new HashMap<>();
    private final AtomicLong rv = new AtomicLong(1);
    private CardFlipDrawStore store;

    private static String todayKey(String identity) {
        return "v2|" + LocalDate.now(ZoneId.of("Asia/Shanghai")) + "|" + identity;
    }

    private static String shardName() {
        return CardFlipDrawStore.CONFIG_MAP_NAME + "-"
            + LocalDate.now(ZoneId.of("Asia/Shanghai")).format(DateTimeFormatter.ofPattern("yyyyMMdd"));
    }

    private ConfigMap putMap(String name, Map<String, String> data) {
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(name);
        meta.setVersion(rv.incrementAndGet());
        cm.setMetadata(meta);
        cm.setData(new HashMap<>(data));
        maps.put(name, cm);
        return cm;
    }

    @BeforeEach
    void setUp() {
        maps.clear();
        when(client.fetch(any(Class.class), any(String.class))).thenAnswer(inv -> {
            ConfigMap cur = maps.get(inv.getArgument(1));
            return cur == null ? Mono.empty() : Mono.just(copy(cur));
        });
        when(client.create(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            String name = cm.getMetadata().getName();
            if (maps.containsKey(name)) {
                return Mono.error(new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT));
            }
            cm.getMetadata().setVersion(rv.incrementAndGet());
            maps.put(name, copy(cm));
            return Mono.just(copy(cm));
        });
        when(client.update(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            String name = cm.getMetadata().getName();
            var cur = maps.get(name);
            if (cur == null || !Objects.equals(cur.getMetadata().getVersion(),
                cm.getMetadata().getVersion())) {
                return Mono.error(new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT));
            }
            cm.getMetadata().setVersion(rv.incrementAndGet());
            maps.put(name, copy(cm));
            return Mono.just(copy(cm));
        });
        when(client.delete(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            maps.remove(cm.getMetadata().getName());
            return Mono.just(cm);
        });
        when(client.listAllNames(any(), any(ListOptions.class), any()))
            .thenAnswer(inv -> Flux.fromIterable(maps.keySet()));
        store = new CardFlipDrawStore(client);
    }

    private static ConfigMap copy(ConfigMap src) {
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(src.getMetadata().getName());
        meta.setVersion(src.getMetadata().getVersion());
        cm.setMetadata(meta);
        cm.setData(src.getData() == null ? new HashMap<>() : new HashMap<>(src.getData()));
        return cm;
    }

    @Test
    void inheritsLegacyTodayRecordsIntoDailyShard() {
        putMap(CardFlipDrawStore.CONFIG_MAP_NAME,
            Map.of(todayKey("ip-abc"), "[\"gn-1\"]"));

        assertThat(store.drawnToday("ip-abc").block()).containsExactly("gn-1");
        DrawResult result = store.recordDraw("ip-abc", "gn-2", "n1", 5, false).block();
        assertThat(result).isNotNull();
        assertThat(result.drawn()).containsExactly("gn-1", "gn-2");
        assertThat(maps).containsKey(shardName());
        assertThat(store.drawnToday("ip-abc").block()).containsExactly("gn-1", "gn-2");
    }

    @Test
    void nonceDedupeIsPersistedAcrossStoreInstances() {
        DrawResult first = store.recordDraw("ip-abc", "gn-1", "same-nonce", 5, false).block();
        assertThat(first.duplicateRequest()).isFalse();

        var anotherStore = new CardFlipDrawStore(client);
        DrawResult replay = anotherStore.recordDraw("ip-abc", "gn-2", "same-nonce", 5, false).block();
        assertThat(replay.duplicateRequest()).isTrue();
        assertThat(anotherStore.drawnToday("ip-abc").block()).containsExactly("gn-1");
    }

    @Test
    void prunesExpiredShardsBeyondRetention() {
        putMap(CardFlipDrawStore.CONFIG_MAP_NAME + "-20200101", Map.of("old", "[\"gn-old\"]"));
        assertThat(maps).containsKey(CardFlipDrawStore.CONFIG_MAP_NAME + "-20200101");

        store.recordDraw("ip-abc", "gn-1", "n1", 5, false).block();

        assertThat(maps).doesNotContainKey(CardFlipDrawStore.CONFIG_MAP_NAME + "-20200101");
        assertThat(maps).containsKey(shardName());
    }

    @Test
    void parseFailureFailClosesForOwnerAndIsolatesOthersWithoutOverwritingSnapshot() {
        String corrupted = "{broken-json";
        putMap(shardName(), new HashMap<>(Map.of(
            todayKey("ip-abc"), "[\"gn-1\"]",
            todayKey("ip-broken"), corrupted)));

        // 坏数据归属者 fail-closed；他人不受影响且坏条目原样保留
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.recordDraw("ip-broken", "gn-2", "n1", 5, false).block())
            .isInstanceOf(IllegalStateException.class);
        assertThat(store.drawnToday("ip-abc").block()).containsExactly("gn-1");
        assertThat(store.recordDraw("ip-abc", "gn-2", "n2", 5, false).block().usedToday()).isEqualTo(2);
        assertThat(maps.get(shardName()).getData().get(todayKey("ip-broken"))).isEqualTo(corrupted);
    }

    @Test
    void dedupAndQuotaSurviveDetailTruncation() {
        // 模拟明细被截断到 1 条后的存量分片：独立去重与额度键仍保留完整状态（HALO-118）
        String dedupKey = todayKey("dedup|ip-abc");
        String quotaKey = todayKey("q|ip-abc");
        putMap(shardName(), Map.of(
            todayKey("ip-abc"), "[\"gn-2\"]",
            dedupKey, "[\"gn-1\",\"gn-2\"]",
            quotaKey, "3"));

        DrawResult duplicate = store.recordDraw("ip-abc", "gn-1", "n-new", 5, false).block();
        assertThat(duplicate.duplicate()).isTrue();
        assertThat(duplicate.usedToday()).isEqualTo(3);

        DrawResult exhausted = store.recordDraw("ip-abc", "gn-3", "n-new2", 3, false).block();
        assertThat(exhausted.quotaExhausted()).isTrue();
        assertThat(exhausted.usedToday()).isEqualTo(3);
        assertThat(store.usedToday("ip-abc").block()).isEqualTo(3);

        DrawResult ok = store.recordDraw("ip-abc", "gn-3", "n-new3", 5, false).block();
        assertThat(ok.usedToday()).isEqualTo(4);
        assertThat(maps.get(shardName()).getData().get(dedupKey)).contains("gn-1", "gn-2", "gn-3");
        assertThat(maps.get(shardName()).getData().get(quotaKey)).isEqualTo("4");
    }

    @Test
    void legacyAccountIpKeyMigratesToAccountOnlyKey() {
        // 旧键 acct-<64hex>-<ip8> → 新键 acct-<64hex>，当日已用额度与去重延续（HALO-292）
        String acct = "a".repeat(32);
        String legacy = "acct-" + acct + "-deadbeef";
        String legacyKey = todayKey(legacy);
        putMap(shardName(), Map.of(
            legacyKey, "[\"gn-1\"]",
            todayKey("dedup|" + legacy), "[\"gn-1\"]",
            todayKey("q|" + legacy), "2"));

        assertThat(store.drawnToday("acct-" + acct).block()).containsExactly("gn-1");
        assertThat(store.usedToday("acct-" + acct).block()).isEqualTo(2);

        DrawResult duplicate = store.recordDraw("acct-" + acct, "gn-1", "n1", 5, false).block();
        assertThat(duplicate.duplicate()).isTrue();
        assertThat(duplicate.usedToday()).isEqualTo(2);
        assertThat(maps.get(shardName()).getData()).doesNotContainKey(legacyKey);

        DrawResult ok = store.recordDraw("acct-" + acct, "gn-2", "n2", 5, false).block();
        assertThat(ok.usedToday()).isEqualTo(3);
        assertThat(maps.get(shardName()).getData().get(todayKey("acct-" + acct)))
            .contains("gn-1", "gn-2");
    }

    @Test
    void singleCorruptedRecordIsIsolatedAndRepairableWithoutStoppingOthers() {
        String broken = "{broken-json";
        putMap(shardName(), Map.of(
            todayKey("ip-abc"), "[\"gn-1\"]",
            todayKey("ip-broken"), broken));

        DrawResult ok = store.recordDraw("ip-abc", "gn-2", "n1", 5, false).block();
        assertThat(ok.usedToday()).isEqualTo(2);
        assertThat(store.drawnToday("ip-abc").block()).containsExactly("gn-1", "gn-2");
        // 坏条目原样隔离保留，供站长定位，不被正常抽卡覆盖丢失
        assertThat(maps.get(shardName()).getData().get(todayKey("ip-broken"))).isEqualTo(broken);

        // 当前身份自身额度键损坏时仍 fail-closed
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.recordDraw("ip-broken", "gn-1", "n2", 5, false).block())
            .isInstanceOf(IllegalStateException.class);

        // 后台修复通道只清理坏键
        assertThat(store.repairCorruptedRecords().block()).isEqualTo(1);
        assertThat(maps.get(shardName()).getData()).doesNotContainKey(todayKey("ip-broken"));
        assertThat(maps.get(shardName()).getData().get(todayKey("ip-abc"))).contains("gn-1", "gn-2");
        assertThat(store.repairCorruptedRecords().block()).isEqualTo(0);
    }

    @Test
    void optimisticConflictRetryMergesWithoutLostUpdate() {
        putMap(shardName(), Map.of(todayKey("ip-abc"), "[\"gn-1\"]"));
        AtomicLong conflicts = new AtomicLong(1);
        Mockito.when(client.update(any(ConfigMap.class))).thenAnswer(inv -> {
            if (conflicts.getAndDecrement() > 0) {
                return Mono.error(new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT));
            }
            ConfigMap cm = inv.getArgument(0);
            String name = cm.getMetadata().getName();
            var cur = maps.get(name);
            if (cur == null || !Objects.equals(cur.getMetadata().getVersion(),
                cm.getMetadata().getVersion())) {
                return Mono.error(new org.springframework.web.server.ResponseStatusException(
                    org.springframework.http.HttpStatus.CONFLICT));
            }
            cm.getMetadata().setVersion(rv.incrementAndGet());
            maps.put(name, copy(cm));
            return Mono.just(copy(cm));
        });

        DrawResult result = store.recordDraw("ip-abc", "gn-2", "n1", 5, false).block();
        assertThat(result).isNotNull();
        assertThat(result.drawn()).containsExactly("gn-1", "gn-2");
        assertThat(store.drawnToday("ip-abc").block()).containsExactly("gn-1", "gn-2");
    }
}
