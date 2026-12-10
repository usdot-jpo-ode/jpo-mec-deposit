package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderMqttClient;

@ExtendWith(OutputCaptureExtension.class)
class ProviderBrokerPublisherTest {
  private static final byte[] UNSIGNED = {0, 0x12};

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final ProviderMqttClient client = mock(ProviderMqttClient.class);

  private ProviderBrokerPublisher publisher(String topic, String format) {
    return new ProviderBrokerPublisher("av",
        Map.of("MAP", new MessageTopic("MAP", topic, format, "BINARY", null)), client, registry);
  }

  private static DepositMessage message(EtxMessageType type, MessageTarget... targets) {
    return new DepositMessage(type, UNSIGNED, Instant.now(), null, null, List.of(targets),
        Set::of);
  }

  private double count(String metric) {
    return registry.get("mec-deposit.provider.mqtt." + metric).tag("provider", "av").counter()
        .count();
  }

  @Test
  void publishesOneTopicPerIntersection() {
    ProviderBrokerPublisher publisher = publisher("MAP/DDOT/@", "UNSIGNED_UPER");
    BrokerPublishPayload payload = publisher.prepare(message(EtxMessageType.MAP,
        MessageTarget.in("9x"), MessageTarget.in("dp"), MessageTarget.in("dp"))).orElseThrow();
    assertEquals(Set.of("MAP/DDOT/9/x", "MAP/DDOT/d/p"), payload.topics());
    assertArrayEquals(UNSIGNED, payload.payload());

    publisher.publish(payload, false);
    verify(client).publish("MAP/DDOT/9/x", UNSIGNED, null, false);
    verify(client).publish("MAP/DDOT/d/p", UNSIGNED, null, false);
  }

  @Test
  void publishesWithTheTopicsQos() {
    ProviderBrokerPublisher publisher = new ProviderBrokerPublisher("av",
        Map.of("MAP", new MessageTopic("MAP", "MAP/@", "UNSIGNED_UPER", "BINARY", null, 1)),
        client, registry);
    BrokerPublishPayload payload =
        publisher.prepare(message(EtxMessageType.MAP, MessageTarget.in("9"))).orElseThrow();
    publisher.publish(payload, false);
    verify(client).publish("MAP/9", UNSIGNED, 1, false);
  }

  @Test
  void messageTypeWithoutTopicIsCountedAndWarnedAboutOnce(CapturedOutput output) {
    ProviderBrokerPublisher publisher = publisher("t", "UNSIGNED_UPER");
    for (int i = 0; i < 3; i++) {
      assertTrue(publisher.prepare(message(EtxMessageType.TIM)).isEmpty());
    }
    assertEquals(3, count("skipped"));
    assertEquals(1, output.getAll().split("no publish topic", -1).length - 1);
  }

  @Test
  void unusableTopicOrFormatIsSkipped() {
    assertTrue(publisher("t/{other}", "UNSIGNED_UPER")
        .prepare(message(EtxMessageType.MAP, MessageTarget.UNKNOWN)).isEmpty());
    assertTrue(publisher("t", "NEW_FORMAT")
        .prepare(message(EtxMessageType.MAP, MessageTarget.UNKNOWN)).isEmpty());
    assertEquals(2, count("skipped"));
  }

  @Test
  void unsignedMessageForSignedFormatIsPublishedAndCounted() {
    assertTrue(publisher("t", "IEEE1609_2_SIGNED_UPER")
        .prepare(message(EtxMessageType.MAP, MessageTarget.UNKNOWN)).isPresent());
    assertEquals(1, count("format.mismatch"));
  }
}
