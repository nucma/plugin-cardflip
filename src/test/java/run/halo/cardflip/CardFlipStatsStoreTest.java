package run.halo.cardflip;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.cardflip.CardFlipStatsStore.TotalStats;

/** 累计计数三态与乐观锁重试契约（HALO-120）。 */
class CardFlipStatsStoreTest {

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final AtomicReference<ConfigMap> stored = new AtomicReference<>();
    private final AtomicLong resourceVersion = new AtomicLong(1);
    private final AtomicBoolean fetchFails = new AtomicBoolean(false);
    private final AtomicInteger updateFailures = new AtomicInteger(0);
    private final AtomicBoolean nonConflictFailure = new AtomicBoolean(false);
    private CardFlipStatsStore store;

    @BeforeEach
    void setUp() {
        stored.set(null);
        fetchFails.set(false);
        updateFailures.set(0);
        nonConflictFailure.set(false);
        when(client.fetch(ConfigMap.class, CardFlipStatsStore.CONFIG_MAP_NAME)).thenAnswer(inv -> {
            if (fetchFails.get()) {
                return Mono.error(new IllegalStateException("storage unavailable"));
            }
            var cur = stored.get();
            return cur == null ? Mono.empty() : Mono.just(copy(cur));
        });
        when(client.create(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap incoming = inv.getArgument(0);
            if (!stored.compareAndSet(null, incoming)) {
                return Mono.error(new ResponseStatusException(HttpStatus.CONFLICT));
            }
            incoming.getMetadata().setVersion(resourceVersion.incrementAndGet());
            return Mono.just(incoming);
        });
        when(client.update(any(ConfigMap.class))).thenAnswer(inv -> {
            if (nonConflictFailure.get()) {
                return Mono.error(new IllegalStateException("write succeeded but response timed out"));
            }
            if (updateFailures.getAndDecrement() > 0) {
                return Mono.error(new ResponseStatusException(HttpStatus.CONFLICT));
            }
            ConfigMap incoming = inv.getArgument(0);
            var cur = stored.get();
            if (cur == null || !Objects.equals(cur.getMetadata().getVersion(),
                incoming.getMetadata().getVersion())) {
                return Mono.error(new ResponseStatusException(HttpStatus.CONFLICT));
            }
            incoming.getMetadata().setVersion(resourceVersion.incrementAndGet());
            stored.set(copy(incoming));
            return Mono.just(copy(incoming));
        });
        store = new CardFlipStatsStore(client);
    }

    /** 模拟 Halo 存储返回独立副本：未成功 update 前的本地修改不得污染服务端快照。 */
    private static ConfigMap copy(ConfigMap src) {
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(src.getMetadata().getName());
        meta.setVersion(src.getMetadata().getVersion());
        cm.setMetadata(meta);
        cm.setData(src.getData() == null ? new HashMap<>() : new HashMap<>(src.getData()));
        return cm;
    }

    private void seedStats(String raw) {
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(CardFlipStatsStore.CONFIG_MAP_NAME);
        meta.setVersion(1L);
        cm.setMetadata(meta);
        cm.setData(new HashMap<>(Map.of("stats", raw)));
        stored.set(cm);
    }

    @Test
    void backfillsOnceOnlyWhenNeverInitializedAndRecordsMarker() {
        TotalStats first = store.ensureInitialized(Mono.just(12L)).block();
        assertThat(first).isNotNull();
        assertThat(first.totalDrawCount()).isEqualTo(12L);
        assertThat(stored.get().getData()).containsKey("initializedAt");

        TotalStats second = store.ensureInitialized(Mono.just(999L)).block();
        assertThat(second.totalDrawCount()).isEqualTo(12L);
        verify(client, times(1)).create(any(ConfigMap.class));
    }

    @Test
    void corruptedDataIsPreservedAndNeverAutoBackfilled() {
        seedStats("{broken-json");
        String original = stored.get().getData().get("stats");

        TotalStats ensured = store.ensureInitialized(Mono.just(50L)).block();
        assertThat(ensured.corrupted()).isTrue();
        assertThat(ensured.isUnknown()).isTrue();
        assertThat(stored.get().getData().get("stats")).isEqualTo(original);

        assertThat(store.get().block().corrupted()).isTrue();
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.incrementTotal(Mono.just(50L)).block())
            .isInstanceOf(IllegalStateException.class);
        assertThat(stored.get().getData().get("stats")).isEqualTo(original);

        // 管理员显式清零允许修复损坏数据
        assertThat(store.resetTotal().block()).isEqualTo(0L);
    }

    @Test
    void missingStatsKeyIsTreatedAsCorruptedAndRepairableByReset() {
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(CardFlipStatsStore.CONFIG_MAP_NAME);
        meta.setVersion(1L);
        cm.setMetadata(meta);
        cm.setData(new HashMap<>(Map.of("initializedAt", "2027-01-01T00:00:00+08:00")));
        stored.set(cm);

        assertThat(store.get().block().corrupted()).isTrue();
        assertThat(store.get().block().isUnknown()).isTrue();
        assertThat(store.ensureInitialized(Mono.just(50L)).block().corrupted()).isTrue();
        assertThat(stored.get().getData()).doesNotContainKey("stats");
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.incrementTotal(Mono.just(50L)).block())
            .isInstanceOf(IllegalStateException.class);
        assertThat(store.resetTotal().block()).isEqualTo(0L);
        assertThat(store.get().block().totalDrawCount()).isEqualTo(0L);
    }

    @Test
    void negativeCountIsTreatedAsCorruptedAndRepairableByExplicitReset() {
        seedStats("{\"totalDrawCount\":-7,\"updatedAt\":\"2027-01-01\"}");
        assertThat(store.get().block().corrupted()).isTrue();
        assertThat(store.ensureInitialized(Mono.just(50L)).block().isUnknown()).isTrue();
        assertThat(stored.get().getData().get("stats")).contains("-7");
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.incrementTotal(Mono.just(50L)).block())
            .isInstanceOf(IllegalStateException.class);
        assertThat(store.resetTotal().block()).isEqualTo(0L);
        assertThat(store.get().block().totalDrawCount()).isEqualTo(0L);
    }

    @Test
    void readFailureReturnsUnknownRatherThanZero() {
        fetchFails.set(true);
        TotalStats got = store.get().block();
        assertThat(got.readFailed()).isTrue();
        assertThat(got.isUnknown()).isTrue();
        assertThat(store.ensureInitialized(Mono.just(50L)).block().readFailed()).isTrue();
        verify(client, times(0)).create(any(ConfigMap.class));
    }

    @Test
    void retriesOnlyOptimisticConflict() {
        seedStats("{\"totalDrawCount\":10,\"updatedAt\":\"2027-01-01\"}");
        updateFailures.set(1);
        assertThat(store.incrementTotal(Mono.just(1L)).block()).isEqualTo(11L);

        org.mockito.Mockito.clearInvocations(client);
        updateFailures.set(0);
        nonConflictFailure.set(true);
        org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> store.incrementTotal(Mono.just(1L)).block())
            .isInstanceOf(IllegalStateException.class);
        // 非冲突错误不重试，避免写成功响应失败时重复 +1
        verify(client, times(1)).update(any(ConfigMap.class));
    }
}
