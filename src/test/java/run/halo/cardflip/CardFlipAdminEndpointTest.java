package run.halo.cardflip;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunctions;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/** 后台设置校验、错误脱敏与 RBAC 契约（HALO-126）。 */
class CardFlipAdminEndpointTest {

    private static final String CM_NAME = "plugin-cardflip-configmap";

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final CardFlipDrawStore drawStore = mock(CardFlipDrawStore.class);
    private final CardFlipStatsStore statsStore = mock(CardFlipStatsStore.class);
    private final AtomicReference<ConfigMap> stored = new AtomicReference<>();
    private WebTestClient web;

    @BeforeEach
    void setUp() {
        stored.set(null);
        when(client.fetch(ConfigMap.class, CM_NAME)).thenAnswer(inv -> Mono.justOrEmpty(stored.get()));
        when(client.create(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            stored.set(cm);
            return Mono.just(cm);
        });
        when(client.update(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            stored.set(cm);
            return Mono.just(cm);
        });
        when(drawStore.todayDrawTotal()).thenReturn(Mono.just(7));
        when(statsStore.get()).thenReturn(Mono.just(new CardFlipStatsStore.TotalStats(42L, "2027-01-01")));
        when(statsStore.ensureInitialized(any())).thenReturn(
            Mono.just(new CardFlipStatsStore.TotalStats(42L, "2027-01-01")));
        when(statsStore.resetTotal()).thenReturn(Mono.just(0L));
        when(drawStore.repairCorruptedRecords()).thenReturn(Mono.just(2));
        var endpoint = new CardFlipAdminEndpoint(client, drawStore, statsStore);
        web = WebTestClient.bindToRouterFunction(RouterFunctions.route()
            .path("/apis/api.cardflip.halo.run/v1alpha1", endpoint::endpoint)
            .build()).build();
    }

    private static final String BASE = "/apis/api.cardflip.halo.run/v1alpha1";

    @Test
    void settingsPatchUsesWhitelistAndBoundsPageUrl() {
        String longUrl = "https://example.com/" + "a".repeat(900);
        web.put().uri(BASE + "/settings")
            .bodyValue(Map.of("basic", Map.of(
                "dailyDrawLimit", 9,
                "allowResetArchive", false,
                "extraInjectedKey", "should-not-persist",
                "pageUrl", longUrl)))
            .exchange().expectStatus().isOk();

        String rawBasic = stored.get().getData().get("basic");
        assertThat(rawBasic).doesNotContain("extraInjectedKey");
        assertThat(rawBasic).contains("\"dailyDrawLimit\":9").contains("\"allowResetArchive\":false");
        assertThat(rawBasic).contains(longUrl.substring(0, 500));
        assertThat(rawBasic).doesNotContain("a".repeat(501));
    }

    @Test
    void allowResetArchiveRequiresStrictBooleanAndDoesNotTurnOffOnMissingField() {
        web.put().uri(BASE + "/settings")
            .bodyValue(Map.of("basic", Map.of("allowResetArchive", true)))
            .exchange().expectStatus().isOk();

        web.put().uri(BASE + "/allow-reset-archive")
            .bodyValue(Map.of())
            .exchange().expectStatus().isBadRequest()
            .expectBody().jsonPath("$.error").isEqualTo("allowResetArchive 必须为 true 或 false");
        web.put().uri(BASE + "/allow-reset-archive")
            .bodyValue(Map.of("allowResetArchive", "null"))
            .exchange().expectStatus().isBadRequest();

        String rawBasic = stored.get().getData().get("basic");
        assertThat(rawBasic).contains("\"allowResetArchive\":true");
    }

    @Test
    void invalidBasicTypesReturn400() {
        web.put().uri(BASE + "/settings")
            .bodyValue(Map.of("basic", Map.of("dailyDrawLimit", "not-a-number")))
            .exchange().expectStatus().isBadRequest();
        web.put().uri(BASE + "/settings")
            .bodyValue(Map.of("basic", Map.of("allowDuplicates", "null")))
            .exchange().expectStatus().isBadRequest();
    }

    @Test
    void errorsDoNotLeakInternalMessages() {
        when(statsStore.resetTotal()).thenReturn(Mono.error(new IllegalStateException("secret-db-password")));
        web.delete().uri(BASE + "/draw-stats").exchange()
            .expectStatus().is5xxServerError()
            .expectBody().jsonPath("$.error").isEqualTo("重置统计失败，请稍后重试")
            .jsonPath("$.error").value(msg -> assertThat(msg.toString()).doesNotContain("secret"));
    }

    @Test
    void corruptedStatsReturnUnknownStatusWithoutBackfill() {
        when(statsStore.ensureInitialized(any())).thenReturn(
            Mono.just(CardFlipStatsStore.TotalStats.corruptedStats()));
        web.get().uri(BASE + "/draw-stats").exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.totalDrawCount").value(v -> assertThat(v).isNull())
            .jsonPath("$.statsStatus").isEqualTo("corrupted")
            .jsonPath("$.todayDrawCount").isEqualTo(7);
    }

    @Test
    void adminCanRepairCorruptedDrawRecordsWithoutLeakingErrors() {
        web.delete().uri(BASE + "/draw-records/bad").exchange()
            .expectStatus().isOk()
            .expectBody().jsonPath("$.ok").isEqualTo(true)
            .jsonPath("$.removed").isEqualTo(2);
        org.mockito.Mockito.verify(drawStore).repairCorruptedRecords();

        when(drawStore.repairCorruptedRecords())
            .thenReturn(Mono.error(new IllegalStateException("secret-storage-error")));
        web.delete().uri(BASE + "/draw-records/bad").exchange()
            .expectStatus().is5xxServerError()
            .expectBody().jsonPath("$.error").value(msg ->
                assertThat(msg.toString()).doesNotContain("secret"));
    }

    @Test
    void roleTemplateCoversAllAdminRoutesAndDoesNotExposeThemToAnonymous() throws Exception {
        String yaml = Files.readString(Path.of("src/main/resources/extensions/roleTemplate.yaml"),
            StandardCharsets.UTF_8);
        String[] parts = yaml.split("---");
        assertThat(parts).hasSize(2);
        assertThat(parts[0]).doesNotContain("api.cardflip.halo.run");
        assertThat(parts[1]).contains("api.cardflip.halo.run", "draw-stats", "settings",
            "allow-reset-archive", "draw-records/bad", "plugin:cardflip:manage");
    }
}
