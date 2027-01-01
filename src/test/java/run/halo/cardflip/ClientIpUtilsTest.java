package run.halo.cardflip;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** 反代场景 XFF 防伪造（HALO-179）。 */
class ClientIpUtilsTest {

    @Test
    void publicClientCannotForgeXff() {
        var peer = new InetSocketAddress("8.8.8.8", 12345);
        String ip = ClientIpUtils.resolve(peer, key -> "1.2.3.4");
        assertThat(ip).isEqualTo("8.8.8.8");
    }

    @Test
    void trustedProxyUsesRightMostValidHop() {
        var peer = new InetSocketAddress("127.0.0.1", 12345);
        Map<String, String> headers = Map.of("X-Forwarded-For", "1.2.3.4, 10.0.0.5");
        assertThat(ClientIpUtils.resolve(peer, headers::get)).isEqualTo("10.0.0.5");
        assertThat(ClientIpUtils.resolve(peer, key -> "not-an-ip")).isEqualTo("127.0.0.1");
    }
}
