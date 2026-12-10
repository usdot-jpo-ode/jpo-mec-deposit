package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import us.dot.its.jpo.ode.mec.deposit.config.RestTemplateConfig;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerClient;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerTokenManager;
import us.dot.its.jpo.ode.mec.deposit.models.mb.mqtt.MbMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.models.provider.ProviderCredentialsResponse;

/** Runs the registry against a real HTTP server, covering each startup failure case. */
@ExtendWith(OutputCaptureExtension.class)
class ProviderRegistryTest {
  private static final String LIST = "/prd/v3/providers";
  private static final String NMI = """
      {"key":"nmi","enabled":true,"futureField":1,"mqtt":{"connectionSource":"STATIC",
       "host":"nmi.example","protocol":"tcp","port":1883,"tls":false,"authType":"NONE"}}""";
  private static final String AV = """
      {"key":"av","enabled":true,"credentialsPath":"/prd/v3/providers/av/credentials",
       "mqtt":{"connectionSource":"STATIC","host":"av.example","protocol":"tcp","port":8883,
       "tls":true,"authType":"USERNAME_PASSWORD","version":"V5"}}""";
  private static final String ETX =
      "{\"key\":\"etx\",\"enabled\":true,\"mqtt\":{\"connectionSource\":\"ETX_CONNECTION\","
          + "\"authType\":\"CLIENT_CERT\"}}";
  private static final String TOPICS = """
      {"provider":"x","publish":[{"messageType":"MAP","messageId":18,"topic":"v1/g32/@/18",
       "payloadFormat":"SOMETHING_NEW","payloadEncoding":"BINARY","qos":1}],
       "subscribe":[{"messageType":"BSM","topic":"v1/g32/@/20"}]}""";

  private static final String RULES = """
      [{"name":"other","geohash":{"symbol":"@","publishPrecision":9},"publish":["v1/g32/@/20|32"]},
       {"name":"x","subscribeLimit":99,"geohash":{"symbol":"@","levels":7,"publishPrecision":5},
       "publish":["v1/g32/@/18|19"],"subscribe":["v1/g32/#"]}]""";

  private record Reply(int status, String body) {
  }

  private final Map<String, Deque<Reply>> replies = new ConcurrentHashMap<>();
  private final List<String> requests = new ArrayList<>();
  private final List<Duration> pauses = new ArrayList<>();
  private HttpServer server;

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/", exchange -> {
      String path = exchange.getRequestURI().getPath();
      requests.add(path);
      exchange.getRequestBody().readAllBytes();
      Deque<Reply> queue = replies.getOrDefault(path, new ArrayDeque<>());
      Reply reply = queue.size() > 1 ? queue.poll() : queue.peek();
      if (reply == null) {
        reply = new Reply(404, "{}");
      }
      byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(reply.status(), body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    });
    server.start();
    reply("/auth/token", 200, "{\"access_token\":\"t\",\"expires_in\":300}");
    reply(LIST, 200, "[" + NMI + "," + AV + "," + ETX + "]");
    reply(LIST + "/nmi/message-topics", 200, TOPICS);
    reply(LIST + "/av/message-topics", 200, TOPICS);
    reply(LIST + "/nmi/acl-rules", 200, RULES);
    reply(LIST + "/av/acl-rules", 200, RULES);
    reply(LIST + "/av/credentials", 200,
        "{\"provider\":\"av\",\"mqtt\":{\"username\":\"u-name\",\"password\":\"s3cr3t-pw\"}}");
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  private void reply(String path, int status, String body) {
    replies.put(path, new ArrayDeque<>(List.of(new Reply(status, body))));
  }

  private ProviderRegistry registry(boolean localEnabled, String... keys) {
    MqttProvidersProperties properties = new MqttProvidersProperties();
    properties.setProviders(List.of(keys));
    MbMqttProperties mb = new MbMqttProperties();
    mb.setEnabled(localEnabled);

    PartnerApiProperties api = PartnerApiProperties.builder()
        .baseUri("http://localhost:" + server.getAddress().getPort()).username("u").password("p")
        .build();
    var rest = new RestTemplateConfig().restTemplate();
    var tokens = new PartnerTokenManager(
        new PartnerClient(new EtxProperties(), api, rest, new ObjectMapper()));
    return new ProviderRegistry(properties, new ProviderClient(api, tokens, rest), mb) {
      @Override
      void pause(Duration delay) {
        pauses.add(delay);
      }
    };
  }

  private static LoadedProvider find(ProviderRegistry registry, String key) {
    return registry.getProviders().stream().filter(p -> p.key().equals(key)).findFirst()
        .orElseThrow();
  }

  @Test
  void loadsTheListedProviders(CapturedOutput output) {
    ProviderRegistry registry = registry(false, " AV ", "nmi", "etx");
    registry.load();

    assertEquals(3, registry.getProviders().size());
    LoadedProvider av = find(registry, "av");
    assertEquals("ssl://av.example:8883", av.brokerUri());
    assertEquals("u-name", av.username());
    assertEquals("s3cr3t-pw", av.password());
    assertEquals("V5", av.mqttVersion());
    LoadedProvider nmi = find(registry, "nmi");
    assertEquals("tcp://nmi.example:1883", nmi.brokerUri());
    assertNull(nmi.username());
    assertNull(nmi.mqttVersion());
    assertEquals(List.of("MAP"), List.copyOf(nmi.publishTopics().keySet()));
    assertEquals("SOMETHING_NEW", nmi.publishTopics().get("MAP").payloadFormat());
    assertEquals(1, nmi.publishTopics().get("MAP").qos());
    assertEquals(new AclRuleResponse.Geohash("@", 5),
        nmi.publishTopics().get("MAP").geohash());
    assertTrue(find(registry, "etx").isEtx());
    assertFalse(requests.contains(LIST + "/nmi/credentials"));
    assertFalse(av.toString().contains("s3cr3t-pw"));
    assertFalse(output.getAll().contains("s3cr3t-pw"));
    assertFalse(output.getAll().contains("u-name"));
  }

  @Test
  void enablingAnUnlistedProviderDoesNotPublishToIt() {
    ProviderRegistry registry = registry(false, "nmi");
    registry.load();
    assertFalse(registry.contains("av"));
  }

  @Test
  void emptyListDoesNotCallTheApi() {
    registry(false).load();
    assertTrue(requests.isEmpty());
  }

  @Test
  void retriesServerErrorsThenSucceeds() {
    replies.put(LIST, new ArrayDeque<>(
        List.of(new Reply(500, "{}"), new Reply(503, "{}"), new Reply(200, "[" + NMI + "]"))));
    ProviderRegistry registry = registry(false, "nmi");
    registry.load();
    assertTrue(registry.contains("nmi"));
    assertEquals(2, pauses.size());
  }

  @Test
  void failsAfterFiveRetriesWhenUnreachable() {
    ProviderRegistry registry = registry(false, "nmi");
    server.stop(0);
    var e = assertThrows(IllegalStateException.class, registry::load);
    assertTrue(e.getMessage().startsWith("Could not load providers from the API"));
    assertEquals(ProviderRegistry.RETRY_DELAYS, pauses);
  }

  @Test
  void rejectedSignInFailsImmediately() {
    reply("/auth/token", 401, "{}");
    var e = assertThrows(IllegalStateException.class, registry(false, "nmi")::load);
    assertTrue(e.getMessage().contains("rejected this service's account"), e.getMessage());
    assertTrue(pauses.isEmpty());
  }

  @Test
  void forbiddenFailsImmediately() {
    reply(LIST, 403, "{}");
    var e = assertThrows(IllegalStateException.class, registry(false, "nmi")::load);
    assertTrue(e.getMessage().contains("rejected this service's account"), e.getMessage());
    assertTrue(pauses.isEmpty());
  }

  @Test
  void missingProviderIsDropped(CapturedOutput output) {
    ProviderRegistry registry = registry(false, "nmi", "gone");
    registry.load();
    assertTrue(registry.contains("nmi"));
    assertFalse(registry.contains("gone"));
    assertTrue(output.getAll().contains("'gone' will not be published to"));
  }

  @Test
  void failsWhenNoProviderIsLeftUnlessLocalBrokerIsEnabled() {
    assertThrows(IllegalStateException.class, registry(false, "gone")::load);
    assertDoesNotThrow(registry(true, "gone")::load);
  }

  @Test
  void providerWhoseTopicsOrCredentialsFailIsDropped() {
    reply(LIST + "/av/credentials", 503, "{}");
    ProviderRegistry registry = registry(false, "nmi", "av");
    registry.load();
    assertTrue(registry.contains("nmi"));
    assertFalse(registry.contains("av"));

    reply(LIST + "/nmi/message-topics", 200, "{\"publish\":[]}");
    assertThrows(IllegalStateException.class, registry(false, "nmi", "av")::load);
  }

  @Test
  void providerWhoseAclRulesFailIsDropped() {
    reply(LIST + "/av/acl-rules", 503, "{}");
    ProviderRegistry registry = registry(false, "nmi", "av");
    registry.load();
    assertTrue(registry.contains("nmi"));
    assertFalse(registry.contains("av"));
  }

  @Test
  void aclRuleMatchesTopicsLevelByLevel() {
    var rule = new AclRuleResponse(null, List.of("v1/g32/@/18|19", "a/+/c", "b/#"));
    for (String topic : List.of("v1/g32/@/19", "a/x/c", "b/x/y")) {
      assertTrue(rule.allowsPublish(topic), topic);
    }
    for (String topic : List.of("v1/g32/@/1", "v1/g32/@", "v1/g32/@/18/x", "a/x/d")) {
      assertFalse(rule.allowsPublish(topic), topic);
    }
  }

  @Test
  void unreadableResponseIsNotRetried() {
    reply(LIST, 200, "not json");
    assertThrows(IllegalStateException.class, registry(false, "nmi")::load);
    assertTrue(pauses.isEmpty());
  }

  @Test
  void credentialsAreNotPrinted() {
    var credentials =
        new ProviderCredentialsResponse(new ProviderCredentialsResponse.Mqtt("user", "pass"));
    assertFalse(credentials.toString().contains("user"));
    assertFalse(credentials.toString().contains("pass"));
  }
}
