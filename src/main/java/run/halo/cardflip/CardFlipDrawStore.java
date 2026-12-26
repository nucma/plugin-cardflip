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
 * 抽卡记录存储：把「设备/IP → 当天已抽卡」写到插件 ConfigMap 的 draw 键。
 *
 * <p>key = {@code date|identity}，identity 优先取客户端设备标识（deviceId），
 * 其次取 IP（设备 + IP 双保险）。value = 当天已抽卡片 id 列表（JSON 数组）。</p>
 */
@Component
public class CardFlipDrawStore {

    /**
     * 抽卡记录单独放一个 ConfigMap。
     *
     * <p>⚠️ 不能拿 {@code plugin-cardflip-configmap} 来存记录：那是插件配置（plugin.yaml 的
     * configMapName），后台「设置 → 保存」走 json-config 接口会<b>整份替换</b>该 ConfigMap 的
     * data —— 记录会被一次保存全部清空。两者必须分开。</p>
     */
    public static final String CONFIG_MAP_NAME = "cardflip-draw-records";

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

    /**
     * 记录键格式：{@code v2|日期|identity}。
     * <p>带 v2 前缀是为了让旧格式的记录（以及任何测试身份）在下一次写入时被清理掉，
     * 避免历史脏数据一直躺在插件 ConfigMap 里。</p>
     */
    private static String keyOf(String identity) {
        return "v2|" + today() + "|" + identity;
    }

    /** 只保留「今天 + v2 格式」的记录；历史日期与旧格式（以及测试身份）一律清掉。 */
    private static boolean isCurrentKey(String key) {
        return key.startsWith("v2|" + today() + "|");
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
                String raw = entry.getValue();
                if (raw == null || raw.isBlank()) continue;
                try {
                    List<String> list = MAPPER.readValue(raw,
                        MAPPER.getTypeFactory().constructCollectionType(List.class, String.class));
                    if (list != null) sum += list.size();
                } catch (Exception ignore) {
                    // 跳过坏记录
                }
            }
            return sum;
        });
    }

    /** 删除指定 identity 当天的抽卡记录（供本地验收后的测试数据清理用）。 */
    public Mono<Void> purgeIdentities(List<String> identities) {
        var keys = identities.stream().map(CardFlipDrawStore::keyOf).toList();
        return readAll().flatMap(all -> {
            keys.forEach(all::remove);
            return writeAll(all);
        });
    }

    /** 读取某 identity 当天已抽卡片 id 列表。 */
    public Mono<List<String>> drawnToday(String identity) {
        if (identity == null || identity.isBlank()) {
            return Mono.just(List.of());
        }
        final String key = keyOf(identity);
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

    /** 追加一次抽卡记录（卡片 id）。并发写 ConfigMap 会 409，冲突时重试（重新读→重算→重写）。 */
    public Mono<Void> recordDraw(String identity, String cardId) {
        return recordWithRetry(identity, cardId, 0);
    }

    private Mono<Void> recordWithRetry(String identity, String cardId, int attempt) {
        if (identity == null || identity.isBlank()) {
            return Mono.empty();
        }
        final String key = keyOf(identity);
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
        }).onErrorResume(e -> attempt < 3
            ? Mono.delay(Duration.ofMillis(60L * (attempt + 1)))
                .then(recordWithRetry(identity, cardId, attempt + 1))
            : Mono.error(e));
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
        // 清理：只保留今天 + 前端设备标识的记录（历史日期 / IP 兜底 / 测试身份一律丢弃）
        data.keySet().removeIf(key -> !isCurrentKey(key));
        // 注意：不要在 update 之后接 .then()——它会把 Mono 变成「空」，
        // 于是外层 switchIfEmpty 每次都走 create 分支 ⇒ 报「检测到有重复的名称」，
        // 而数据其实早已写入（前端收到 400 就以为上报失败）。
        // 正确写法：switchIfEmpty 挂在 Mono<Extension> 上，.then() 放到最后。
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
