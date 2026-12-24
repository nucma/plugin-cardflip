package run.halo.cardflip;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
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
 * 抽卡记录存储：把「设备/IP → 当天已抽卡」写到插件 ConfigMap 的 draw 键。
 *
 * <p>key = {@code date|identity}，identity 优先取客户端设备标识（deviceId），
 * 其次取 IP（设备 + IP 双保险）。value = 当天已抽卡片 id 列表（JSON 数组）。</p>
 */
@Component
public class CardFlipDrawStore {

    /** 与 plugin.yaml 的 configMapName 一致。 */
    public static final String CONFIG_MAP_NAME = "plugin-cardflip-configmap";

    /** ConfigMap 里存抽卡记录的键名。 */
    public static final String DRAW_KEY = "draw";

    private static final Logger log = LoggerFactory.getLogger(CardFlipDrawStore.class);

    private final ReactiveExtensionClient client;

    public CardFlipDrawStore(ReactiveExtensionClient client) {
        this.client = client;
    }

    private static final ObjectMapper MAPPER = new ObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    /** 当天日期（Asia/Shanghai）。 */
    private static String today() {
        return LocalDate.now(ZoneId.of("Asia/Shanghai")).toString();
    }

    /** 读取某 identity 当天已抽卡片 id 列表。 */
    public Mono<List<String>> drawnToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(List.of());
        }
        final String key = today() + "|" + identity;
        return readAll().map(all -> {
            var raw = all.get(key);
            if (raw == null || raw.isBlank()) {
                return new ArrayList<String>();
            }
            try {
                java.util.List<String> list = MAPPER.readValue(raw,
                    MAPPER.getTypeFactory().constructCollectionType(List.class, String.class));
                return list == null ? new ArrayList<String>() : new ArrayList<String>(list);
            } catch (Exception e) {
                log.warn("解析抽卡记录失败（按空处理）: {}", e.toString());
                return new ArrayList<String>();
            }
        });
    }

    /** 追加一次抽卡记录（卡片 id）。 */
    public Mono<Void> recordDraw(String identity, String cardId) {
        if (identity == null || identity.isBlank()) {
            return Mono.empty();
        }
        final String key = today() + "|" + identity;
        return drawnToday(identity).flatMap(existing -> {
            existing.add(cardId);
            return readAll().flatMap(all -> {
                try {
                    all.put(key, MAPPER.writeValueAsString(existing));
                } catch (Exception e) {
                    return Mono.<Void>error(e);
                }
                return writeAll(all);
            });
        });
    }

    private Mono<Map<String, String>> readAll() {
        Map<String, String> empty = new HashMap<String, String>();
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .map(cm -> {
                Map<String, String> m = cm.getData() == null
                    ? new HashMap<String, String>() : new HashMap<String, String>(cm.getData());
                return m;
            })
            .defaultIfEmpty(empty)
            .onErrorReturn(empty);
    }

    private Mono<Void> writeAll(Map<String, String> data) {
        return client.fetch(ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(existing -> {
                existing.setData(data);
                return client.update(existing).then();
            })
            .switchIfEmpty(Mono.defer(() -> {
                var cm = new ConfigMap();
                var metadata = new Metadata();
                metadata.setName(CONFIG_MAP_NAME);
                cm.setMetadata(metadata);
                cm.setData(data);
                return client.create(cm).then();
            }));
    }
}
