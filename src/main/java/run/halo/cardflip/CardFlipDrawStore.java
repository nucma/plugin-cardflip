package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import reactor.core.publisher.Mono;

/**
 * 抽卡记录存储：把「身份 → 当天已抽卡」写到插件 ConfigMap 的 draw 键。
 *
 * <p>身份由服务端从客户端 IP 归一并哈希生成，不接受客户端自报 device 决定额度。
 * 读失败时向上传播而不是返回空表，避免一次瞬时错误清空当天记录。</p>
 */
@Component
public class CardFlipDrawStore {

    public static final String CONFIG_MAP_NAME = "cardflip-draw-records";
    public static final String DRAW_KEY = "draw";

    private static final Logger log = LoggerFactory.getLogger(CardFlipDrawStore.class);

    private final ReactiveExtensionClient client;

    public CardFlipDrawStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /** 单次写入结果；quotaExhausted / duplicate 时不会落盘。 */
    public record DrawResult(List<String> drawn, boolean quotaExhausted, boolean duplicate) {
        public static DrawResult empty() {
            return new DrawResult(List.of(), false, false);
        }
    }

    private static String today() {
        return LocalDate.now(ZoneId.of("Asia/Shanghai")).toString();
    }

    private static String keyOf(String identity) {
        return "v2|" + today() + "|" + identity;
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
                if (entry.getKey() == null || !entry.getKey().startsWith(prefix)) {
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
     * 每日额度与不允许重复均由服务端在同一快照内校验。
     */
    public Mono<DrawResult> recordDraw(String identity, String cardId,
                                       int dailyDrawLimit, boolean allowDuplicates) {
        return recordWithRetry(identity, cardId, dailyDrawLimit, allowDuplicates, 0);
    }

    private Mono<DrawResult> recordWithRetry(String identity, String cardId,
                                             int dailyDrawLimit, boolean allowDuplicates,
                                             int attempt) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(DrawResult.empty());
        }
        final String key = keyOf(identity);
        return readAll().flatMap(all -> {
            List<String> existing = parseList(all.get(key));
            if (dailyDrawLimit > 0 && existing.size() >= dailyDrawLimit) {
                return Mono.just(new DrawResult(existing, true, false));
            }
            if (!allowDuplicates && existing.contains(cardId)) {
                return Mono.just(new DrawResult(existing, false, true));
            }
            List<String> updated = new ArrayList<>(existing);
            updated.add(cardId);
            try {
                all.put(key, MAPPER.writeValueAsString(updated));
            } catch (Exception e) {
                return Mono.error(e);
            }
            return writeAll(all).thenReturn(new DrawResult(updated, false, false));
        }).onErrorResume(e -> attempt < 3
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                .then(recordWithRetry(identity, cardId, dailyDrawLimit, allowDuplicates, attempt + 1))
            : Mono.error(e));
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

    private Mono<Map<String, String>> readAll() {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .map(cm -> {
                Map<String, String> data = cm.getData() == null
                    ? new HashMap<>() : new HashMap<>(cm.getData());
                return data;
            })
            .defaultIfEmpty(new HashMap<String, String>());
    }

    private Mono<Void> writeAll(Map<String, String> data) {
        // 只保留今天 + v2 格式的记录；历史日期一律丢弃
        data.keySet().removeIf(key -> !isCurrentKey(key));
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(existing -> {
                existing.setData(data);
                return client.update(existing);
            })
            .switchIfEmpty(Mono.defer(() -> {
                var cm = new ConfigMap();
                var metadata = new Metadata();
                metadata.setName(CONFIG_MAP_NAME);
                cm.setMetadata(metadata);
                cm.setData(data);
                return client.create(cm);
            }))
            .then();
    }
}
