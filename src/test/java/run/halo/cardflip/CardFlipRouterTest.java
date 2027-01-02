package run.halo.cardflip;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Sort;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.cardflip.CardFlipRouter.GoodnightLetterView;
import run.halo.cardflip.CardFlipRouter.SignupView;

/** 抽卡公开接口安全契约：匿名调试路由下线、GET 副作用下线、卡池同意过滤与脱敏、额度校验、降级与静态资源防护。 */
class CardFlipRouterTest {

    private static final String BASE = "/apis/api.plugin.halo.run/v1alpha1";

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final CardFlipSetting setting = mock(CardFlipSetting.class);
    private final CardFlipDrawStore drawStore = mock(CardFlipDrawStore.class);
    private final CardFlipStatsStore statsStore = mock(CardFlipStatsStore.class);
    private final AtomicReference<ConfigMap> receiptCm = new AtomicReference<>();

    @BeforeEach
    void setUpReceiptStore() {
        receiptCm.set(null);
        when(client.fetch(org.mockito.ArgumentMatchers.eq(ConfigMap.class),
            org.mockito.ArgumentMatchers.eq(CardFlipRouter.RECEIPT_CODE_CM)))
            .thenAnswer(inv -> Mono.justOrEmpty(receiptCm.get()));
        when(client.create(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            receiptCm.set(cm);
            return Mono.just(cm);
        });
        when(client.update(any(ConfigMap.class))).thenAnswer(inv -> {
            ConfigMap cm = inv.getArgument(0);
            receiptCm.set(cm);
            return Mono.just(cm);
        });
    }

    private WebTestClient web() {
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        var publicEndpoint = new CardFlipPublicEndpoint(router);
        RouterFunction<ServerResponse> combined = RouterFunctions.route()
            .add(router)
            .path(BASE, () -> publicEndpoint.endpoint())
            .build();
        return WebTestClient.bindToRouterFunction(combined)
            .configureClient()
            .exchangeStrategies(org.springframework.web.reactive.function.client.ExchangeStrategies.builder()
                .codecs(c -> c.defaultCodecs().maxInMemorySize(4 * 1024 * 1024))
                .build())
            .build();
    }

    private static final Instant SIGNUP_CREATED = Instant.parse("2027-01-01T12:00:00Z");

    private SignupView signup(String name, String status, String email, String wish, Boolean exchangeSelected) {
        var view = new SignupView();
        var meta = new Metadata();
        meta.setName(name);
        meta.setCreationTimestamp(SIGNUP_CREATED);
        view.setMetadata(meta);
        var spec = new SignupView.Spec();
        spec.setStatus(status);
        spec.setEmail(email);
        spec.setWish(wish);
        spec.setNickname("同学");
        spec.setExchangeSelected(exchangeSelected);
        view.setSpec(spec);
        return view;
    }

    private void stubSignups(SignupView... views) {
        when(client.listAll(any(), any(), any(Sort.class))).thenReturn(Flux.empty());
        when(client.listAll(org.mockito.ArgumentMatchers.eq(SignupView.class),
            any(ListOptions.class), any(Sort.class))).thenReturn(Flux.just(views));
        when(client.countBy(org.mockito.ArgumentMatchers.eq(GoodnightLetterView.class), any(ListOptions.class)))
            .thenReturn(Mono.just(3L));
    }

    @Test
    void diagnosticRoutesAndGetRecordAreGone() {
        var web = web();
        web.get().uri("/cardflip/api/settings-raw").exchange().expectStatus().isNotFound();
        web.get().uri("/cardflip/api/settings-rebuild").exchange().expectStatus().isNotFound();
        web.get().uri("/cardflip/api/record?device=spoof&cardId=gn-exchange-n1-1")
            .exchange().expectStatus().isNotFound();
        web.get().uri("/cardflip/api/my-card?email=a@qq.com")
            .exchange().expectStatus().isNotFound();
    }

    @Test
    void cardsApplyConsentFilterAndHideUuid() {
        stubSignups(
            signup("uuid-pending", "PENDING", "p@qq.com", "尚未审核的寄语内容", true),
            signup("uuid-optout", "SENT", "o@qq.com", "明确拒绝公开的寄语", false),
            signup("uuid-sent", "SENT", "s@qq.com", "已经确认公开的寄语内容", true),
            signup("uuid-legacy", "SENT", "l@qq.com", "旧数据无同意字段按未同意排除", null));

        var web = web();
        var body = web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.letterTasks").isEqualTo(3)
            .jsonPath("$.count").isEqualTo(1)
            .jsonPath("$.cards[0].code").doesNotExist()
            .jsonPath("$.cards[0].source").doesNotExist()
            .returnResult().getResponseBody();
        assertThat(new String(body)).contains("已经确认公开的寄语内容")
            .doesNotContain("明确拒绝公开").doesNotContain("尚未审核").doesNotContain("旧数据无同意字段");

        // 报名撤回后缓存失效钩子即时生效，无需等 15 秒 TTL
        stubSignups();
        web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.count").isEqualTo(1);
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        router.invalidateSignupCache();
        var refreshed = WebTestClient.bindToRouterFunction(router).build();
        refreshed.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.count").isEqualTo(0);
        verify(client, times(0)).listAll(org.mockito.ArgumentMatchers.eq(GoodnightLetterView.class),
            any(ListOptions.class), any(Sort.class));
    }

    @Test
    void cardIdsRemainStableAcrossInsertions() {
        var a = signup("aaa", "SENT", "a@qq.com", "A", true);
        var b = signup("bbb", "SENT", "b@qq.com", "B", true);
        stubSignups(a, b);
        var first = web().get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody(String.class).returnResult().getResponseBody();
        assertThat(first).contains("gn-exchange-");

        stubSignups(signup("000", "SENT", "z@qq.com", "Z", true), a, b);
        var second = web().get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody(String.class).returnResult().getResponseBody();
        assertThat(second).contains(first.substring(first.indexOf("\"id\""), first.indexOf("\"id\"") + 45));
    }

    @Test
    void recordValidatesCardAgainstPoolAndReplaysPersistentNonce() {
        stubSignups(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        var cfg = new CardFlipSetting.BasicConfig();
        cfg.setDailyDrawLimit(1);
        cfg.setAllowDuplicates(false);
        when(setting.get()).thenReturn(Mono.just(cfg));
        when(drawStore.recordDraw(any(), any(), any(), org.mockito.ArgumentMatchers.eq(1),
            org.mockito.ArgumentMatchers.eq(false)))
            .thenReturn(Mono.just(new CardFlipDrawStore.DrawResult(List.of("gn-exchange-1"), false, false, false)))
            .thenReturn(Mono.just(new CardFlipDrawStore.DrawResult(List.of("gn-exchange-1"), false, false, true)));
        when(drawStore.todayDrawTotal()).thenReturn(Mono.just(1));
        when(statsStore.incrementTotal(any())).thenReturn(Mono.just(1L));

        var web = web();
        // 从公开卡池读出稳定派生的真实卡 id
        String realId = new String(web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.cards[0].id").isNotEmpty()
            .returnResult().getResponseBody()).replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");
        assertThat(realId).startsWith("gn-exchange-");

        web.post().uri(BASE + "/plugins/PluginCardFlip/records")
            .bodyValue(Map.of("cardId", "forged-id", "nonce", "n1"))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.reason").isEqualTo("invalid_card");

        web.post().uri(BASE + "/plugins/PluginCardFlip/records")
            .bodyValue(Map.of("cardId", realId, "nonce", "n2"))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.ok").isEqualTo(true);
        web.post().uri(BASE + "/plugins/PluginCardFlip/records")
            .bodyValue(Map.of("cardId", realId, "nonce", "n2"))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.reason").isEqualTo("duplicate_request");
    }

    @Test
    void myCardUsesRandomStoredReceiptHashAndOwnCardSkipsConsentFilter() {
        stubSignups(
            signup("uuid-optout", "SENT", "opt@qq.com", "拒绝公开的本人寄语", false),
            signup("uuid-legacy", "SENT", "l@qq.com", "未明示同意的本人寄语", null),
            signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        String optCode = router.issueReceiptCode("uuid-optout", "opt@qq.com").block();
        String sentCode = router.issueReceiptCode("uuid-sent", "s@qq.com").block();
        assertThat(optCode).isNotBlank().isNotEqualTo(sentCode);
        // 只存 SHA-256 哈希，不存明文；报名时间不可推导凭证（HALO-322）
        assertThat(receiptCm.get().getData().values())
            .containsExactlyInAnyOrder(CardFlipRouter.sha256Hex(optCode), CardFlipRouter.sha256Hex(sentCode))
            .doesNotContain(optCode, sentCode);
        assertThat(optCode).isNotEqualTo("QWERTYUIOPQQQQQQ").doesNotContain("QWERTYUIOP");

        var web = web();
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "S@qq.com", "receiptCode", sentCode))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(true)
            .jsonPath("$.card.code").doesNotExist()
            .jsonPath("$.card.source").doesNotExist();
        // 未同意 / 存量 null 的本人凭真实回执仍可查本人卡（HALO-122）
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "opt@qq.com", "receiptCode", optCode))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(true)
            .jsonPath("$.card.body").isEqualTo("拒绝公开的本人寄语")
            .jsonPath("$.card.code").doesNotExist();
        // 他人凭证不可复用
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "l@qq.com", "receiptCode", optCode))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(false);
    }

    @Test
    void stateFailsClosedAndGoodnightErrorsDegradeWithout500() {
        when(setting.get()).thenReturn(Mono.error(new IllegalStateException("settings down")));
        when(setting.copy()).thenReturn(Mono.just(new CardFlipSetting.CopyConfig()));
        when(drawStore.drawnToday(any())).thenReturn(Mono.just(List.of()));
        when(drawStore.usedToday(any())).thenReturn(Mono.just(0));
        WebTestClient web = web();
        web.get().uri("/cardflip/api/state").exchange().expectStatus().isEqualTo(503)
            .expectBody().jsonPath("$.degraded").isEqualTo(true);

        when(client.countBy(any(), any())).thenReturn(Mono.error(new IllegalStateException("goodnight absent")));
        when(client.listAll(org.mockito.ArgumentMatchers.eq(SignupView.class),
            any(ListOptions.class), any(Sort.class))).thenReturn(Flux.error(new IllegalStateException("goodnight absent")));
        web.get().uri("/cardflip/api/cards").exchange().expectStatus().isEqualTo(503)
            .expectBody().jsonPath("$.degraded").isEqualTo(true)
            .jsonPath("$.cards").isEmpty();
    }

    @Test
    void myCardUsesIndexedEmailQueryAndSupportsAnnotationHash() {
        var annotated = signup("uuid-annotated", "SENT", "a@qq.com", "注解同源凭证寄语", true);
        String code = CardFlipRouter.randomReceiptCode();
        var meta = annotated.getMetadata();
        meta.setAnnotations(Map.of(CardFlipRouter.RECEIPT_HASH_ANNOTATION, CardFlipRouter.sha256Hex(code)));
        stubSignups(annotated);
        var web = web();
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "A@qq.com", "receiptCode", code))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(true)
            .jsonPath("$.card.body").isEqualTo("注解同源凭证寄语");
        var optionsCaptor = org.mockito.ArgumentCaptor.forClass(ListOptions.class);
        verify(client, org.mockito.Mockito.atLeastOnce()).listAll(
            org.mockito.ArgumentMatchers.eq(SignupView.class), optionsCaptor.capture(), any(Sort.class));
        assertThat(optionsCaptor.getAllValues()).anyMatch(o -> o.toCondition() != null
            && String.valueOf(o.toCondition()).contains("spec.email"));
        // 仅凭邮箱或错误凭证不得查他人卡（HALO-122）
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "A@qq.com"))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(false);
        web.post().uri(BASE + "/plugins/PluginCardFlip/my-card")
            .bodyValue(Map.of("email", "A@qq.com", "receiptCode", "WRONGCODE12345"))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.found").isEqualTo(false);
    }

    @Test
    void identityUsesAccountDigestWhenLoggedInAndIpDigestForAnonymous() {
        String accountIp1 = CardFlipRouter.identityOf("10.0.0.1", "alice");
        String accountIp2 = CardFlipRouter.identityOf("10.0.0.2", "alice");
        assertThat(accountIp1).startsWith("acct-").isEqualTo(accountIp2);
        assertThat(CardFlipRouter.identityOf("10.0.0.1", "bob")).isNotEqualTo(accountIp1);
        assertThat(CardFlipRouter.identityOf("10.0.0.1", null))
            .isEqualTo(CardFlipRouter.identityOf("10.0.0.1", "anonymousUser"))
            .startsWith("ip-");
    }

    @Test
    void assetServesWoff2WithCacheHeadersAndBlocksTraversal() {
        WebTestClient web = web();
        var res = web.get().uri("/cardflip/src/fonts/jinling-gb.woff2").exchange()
            .expectStatus().isOk()
            .expectHeader().valueEquals("Content-Type", "font/woff2")
            .expectHeader().exists("ETag")
            .expectHeader().exists("Cache-Control")
            .expectBody(byte[].class).returnResult();
        String etag = res.getResponseHeaders().getETag();
        assertThat(etag).isNotBlank();
        web.get().uri("/cardflip/src/fonts/jinling-gb.woff2")
            .header("If-None-Match", etag)
            .exchange().expectStatus().isEqualTo(304);

        web.get().uri("/cardflip/src/%2e%2e/%2e%2e/plugin.yaml").exchange().expectStatus().isNotFound();
        web.get().uri("/cardflip/src/..%2f..%2fplugin.yaml").exchange().expectStatus().isNotFound();
        web.get().uri("/cardflip/src/..\\..\\plugin.yaml").exchange().expectStatus().isNotFound();
    }

    @Test
    void watcherLifecycleIsDisposableAndInvalidatesCacheOnlyWhileActive() {
        stubSignups(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        var watcher = router.watcher();
        var hookRuns = new AtomicInteger();
        var unregistered = new AtomicBoolean();
        assertThat(watcher.isDisposed()).isFalse();
        watcher.registerDisposeHook(() -> {
            hookRuns.incrementAndGet();
            unregistered.set(true);
        });

        var web = WebTestClient.bindToRouterFunction(router).build();
        web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.count").isEqualTo(1);
        // 报名撤回触发 Watcher 后缓存即时失效
        stubSignups();
        watcher.onDelete(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.count").isEqualTo(0);

        // 停用/重载释放后注销并停止响应，不累积旧引用（HALO-287）
        router.close();
        assertThat(watcher.isDisposed()).isTrue();
        assertThat(unregistered.get()).isTrue();
        assertThat(hookRuns.get()).isEqualTo(1);
        stubSignups(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        watcher.onAdd(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        assertThat(hookRuns.get()).isEqualTo(1);
    }

    @Test
    void assetCacheHasBoundedTotalBytesAndLetterCountIsCached() {
        stubSignups(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        router.assetCacheTotalLimit = 1024;
        var web = WebTestClient.bindToRouterFunction(router).build();
        for (String path : List.of("/cardflip/src/fonts/jinling-gb.woff2",
            "/cardflip/assets/brand/stage-optical-light.webp",
            "/cardflip/src/cards-config.js",
            "/cardflip/src/main.js")) {
            web.get().uri(path).exchange().expectStatus().isOk();
        }
        assertThat(router.assetCacheTotalBytes()).isLessThanOrEqualTo(1024);
        assertThat(router.assetCacheEntryCount()).isLessThanOrEqualTo(128);

        // cards 的来信计数与卡池共用缓存，连续请求只查一次 countBy（HALO-124）
        web.get().uri("/cardflip/api/cards").exchange().expectStatus().isOk();
        web.get().uri("/cardflip/api/cards").exchange().expectStatus().isOk();
        verify(client, times(1)).countBy(org.mockito.ArgumentMatchers.eq(GoodnightLetterView.class),
            any(ListOptions.class));
    }

    @Test
    void stateFailsClosedWhenOwnQuotaDataIsCorrupted() {
        var cfg = new CardFlipSetting.BasicConfig();
        cfg.setDailyDrawLimit(5);
        when(setting.get()).thenReturn(Mono.just(cfg));
        when(setting.copy()).thenReturn(Mono.just(new CardFlipSetting.CopyConfig()));
        when(drawStore.drawnToday(any())).thenReturn(Mono.error(new IllegalStateException("quota corrupted")));
        when(drawStore.usedToday(any())).thenReturn(Mono.error(new IllegalStateException("quota corrupted")));

        web().get().uri("/cardflip/api/state").exchange().expectStatus().isEqualTo(503)
            .expectBody().jsonPath("$.degraded").isEqualTo(true);
    }

    @Test
    void stateUsesIndependentQuotaCountRatherThanTruncatedDetailSize() {
        var cfg = new CardFlipSetting.BasicConfig();
        cfg.setDailyDrawLimit(5);
        when(setting.get()).thenReturn(Mono.just(cfg));
        when(setting.copy()).thenReturn(Mono.just(new CardFlipSetting.CopyConfig()));
        when(drawStore.drawnToday(any())).thenReturn(Mono.just(List.of("gn-2")));
        when(drawStore.usedToday(any())).thenReturn(Mono.just(4));

        web().get().uri("/cardflip/api/state").exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.usedToday").isEqualTo(4)
            .jsonPath("$.remaining").isEqualTo(1)
            .jsonPath("$.drawnIds.length()").isEqualTo(1);
    }

    @Test
    void rateWindowSlidesAndResetsAfter60Seconds() {
        var router = new CardFlipRouter(client, setting, drawStore, statsStore);
        long t0 = 1_700_000_000_000L;
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 1_000L)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 2_000L)).isFalse();
        // 窗口到期后重置起点与计数，新窗口仍按 limit 限流（HALO-326）
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 60_000L)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 61_000L)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 62_000L)).isFalse();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 200_000L)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 201_000L)).isTrue();
        assertThat(router.rateAllowed("state:1.1.1.1", 2, t0 + 202_000L)).isFalse();
    }

    @Test
    void recordRequiresNonceToPreventRetryDoubleCounting() {
        stubSignups(signup("uuid-sent", "SENT", "s@qq.com", "公开寄语内容", true));
        var cfg = new CardFlipSetting.BasicConfig();
        cfg.setDailyDrawLimit(5);
        when(setting.get()).thenReturn(Mono.just(cfg));
        var web = web();
        String realId = new String(web.get().uri("/cardflip/api/cards").exchange()
            .expectStatus().isOk().expectBody().jsonPath("$.cards[0].id").isNotEmpty()
            .returnResult().getResponseBody()).replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");
        web.post().uri(BASE + "/plugins/PluginCardFlip/records")
            .bodyValue(Map.of("cardId", realId))
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.reason").isEqualTo("missing_nonce");
        verify(drawStore, org.mockito.Mockito.never()).recordDraw(any(), any(), any(), any(Integer.class), any(Boolean.class));
    }

    @Test
    void safeRelativePathNormalization() {
        assertThat(CardFlipRouter.isSafeRelativePath("src/main.js")).isTrue();
        assertThat(CardFlipRouter.isSafeRelativePath("assets/brand/stage-optical-light.webp")).isTrue();
        assertThat(CardFlipRouter.isSafeRelativePath("../plugin.yaml")).isFalse();
        assertThat(CardFlipRouter.isSafeRelativePath("%2e%2e/plugin.yaml")).isFalse();
        assertThat(CardFlipRouter.isSafeRelativePath("..%2fplugin.yaml")).isFalse();
        assertThat(CardFlipRouter.isSafeRelativePath("src\\..\\plugin.yaml")).isFalse();
        assertThat(CardFlipRouter.isSafeRelativePath("src/%00/plugin.yaml")).isFalse();
    }
}
