package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;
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
  void retainedMapsInOneCellAreIndependentAndLiveMapsAreNeverRetained() {
    when(client.isMqttV5()).thenReturn(true);
    ProviderBrokerPublisher publisher = new ProviderBrokerPublisher("v2x", Map.of("MAP",
        new MessageTopic("MAP", "MAP/DDOT/@/mapDeploymentId", "UNSIGNED_UPER", "BINARY",
            null, 1, true, 600L)), client, registry);
    for (long id : List.of(11L, 12L)) {
      DepositMessage map = routedMap(id, Retention.retain(null));
      publisher.publish(publisher.prepare(map).orElseThrow());
      verify(client).publish("MAP/DDOT/9/x/" + id, UNSIGNED, 1, true, 600L);
    }
    publisher.publish(publisher.prepare(routedMap(11L, Retention.clear("requested"))).orElseThrow());
    verify(client).publish(eq("MAP/DDOT/9/x/11"), aryEq(new byte[0]), eq(1), eq(true), isNull());
    assertTrue(publisher.prepare(routedMap(0L, Retention.clear("requested"))).isEmpty());
    assertTrue(publisher.prepare(routedMap(0L, Retention.retain(null))).isEmpty());
    publisher.publish(publisher.prepare(message(EtxMessageType.MAP, MessageTarget.in("9x")))
        .orElseThrow());
    verify(client).publish("MAP/DDOT/9/x/live", UNSIGNED, 1, false, 600L);
  }

  private static DepositMessage routedMap(long id, Retention retention) {
    return new DepositMessage(EtxMessageType.MAP, UNSIGNED, Instant.now(), null, null,
        List.of(new MessageTarget(null, null, "9x", id)), Set::of, retention);
  }

  @Test
  void publishesOneTopicPerIntersection() {
    ProviderBrokerPublisher publisher = publisher("MAP/DDOT/@", "UNSIGNED_UPER");
    BrokerPublishPayload payload = publisher.prepare(message(EtxMessageType.MAP,
        MessageTarget.in("9x"), MessageTarget.in("dp"), MessageTarget.in("dp"))).orElseThrow();
    assertEquals(Set.of("MAP/DDOT/9/x", "MAP/DDOT/d/p"), payload.topics());
    assertArrayEquals(UNSIGNED, payload.payload());

    publisher.publish(payload);
    verify(client).publish("MAP/DDOT/9/x", UNSIGNED, null, false, null);
    verify(client).publish("MAP/DDOT/d/p", UNSIGNED, null, false, null);
  }

  @Test
  void publishesWithTheTopicsQos() {
    ProviderBrokerPublisher publisher = new ProviderBrokerPublisher("av",
        Map.of("MAP", new MessageTopic("MAP", "MAP/@", "UNSIGNED_UPER", "BINARY", null, 1, null, null)),
        client, registry);
    BrokerPublishPayload payload =
        publisher.prepare(message(EtxMessageType.MAP, MessageTarget.in("9"))).orElseThrow();
    publisher.publish(payload);
    verify(client).publish("MAP/9", UNSIGNED, 1, false, null);
  }

  private ProviderBrokerPublisher retainingPublisher(boolean retain, boolean mqttV5) {
    when(client.isMqttV5()).thenReturn(mqttV5);
    return new ProviderBrokerPublisher("av", Map.of("TIM", new MessageTopic("TIM",
        "TIM/unsigned/J2735/@", "UNSIGNED_UPER", "BINARY", null, 1, retain, 600L)), client,
        registry);
  }

  private static DepositMessage tim(Retention retention) {
    return new DepositMessage(EtxMessageType.TIM, UNSIGNED, Instant.now(), null, null,
        List.of(MessageTarget.in("9x")), Set::of, retention);
  }

  @Test
  void retainsWithExpiryCappedByTheTopic() {
    ProviderBrokerPublisher publisher = retainingPublisher(true, true);
    publisher.publish(publisher.prepare(tim(Retention.retain(120L))).orElseThrow());
    publisher.publish(publisher.prepare(tim(Retention.retain(null))).orElseThrow());
    verify(client).publish("TIM/unsigned/J2735/9/x", UNSIGNED, 1, true, 120L);
    verify(client).publish("TIM/unsigned/J2735/9/x", UNSIGNED, 1, true, 600L);
    assertEquals(2, count("retained"));
  }

  @Test
  void notRetainedUnlessTheTopicAllowsItOnMqtt5() {
    for (ProviderBrokerPublisher publisher : List.of(retainingPublisher(false, true),
        retainingPublisher(true, false))) {
      BrokerPublishPayload payload = publisher.prepare(tim(Retention.retain(120L))).orElseThrow();
      assertFalse(payload.retain());

      assertTrue(publisher.prepare(tim(Retention.clear("requested"))).isEmpty());
    }
    assertNull(retainingPublisher(true, false).prepare(tim(Retention.NONE))
        .orElseThrow().expirySeconds());
    assertEquals(600L, retainingPublisher(false, true).prepare(tim(Retention.NONE))
        .orElseThrow().expirySeconds());
    // A message that doesn't ask to be retained isn't.
    assertFalse(retainingPublisher(true, true).prepare(tim(Retention.NONE)).orElseThrow()
        .retain());
  }

  @Test
  void cancellationClearsEvenWhenEveryLivePublishFails() {
    ProviderBrokerPublisher publisher = retainingPublisher(true, true);
    BrokerPublishPayload cancel = publisher.prepare(tim(Retention.cancel("cancelled")))
        .orElseThrow();
    doThrow(new MessageNotSentException("rate_limit")).when(client)
        .publish("TIM/unsigned/J2735/9/x", UNSIGNED, 1, false, 600L);
    assertThrows(MessageNotSentException.class, () -> publisher.publish(cancel));
    verify(client).publish(eq("TIM/unsigned/J2735/9/x"), aryEq(new byte[0]), eq(1),
        eq(true), isNull());
  }

  @Test
  void partialCancellationClearsEveryTarget() {
    ProviderBrokerPublisher publisher = retainingPublisher(true, true);
    BrokerPublishPayload cancel = new BrokerPublishPayload(Set.of("a", "b"), UNSIGNED,
        1, false, 600L, true, "cancelled");
    doThrow(new MessageNotSentException("rate_limit")).when(client)
        .publish("a", UNSIGNED, 1, false, 600L);
    assertEquals(Set.of("b"), publisher.publish(cancel));
    for (String topic : cancel.topics()) {
      verify(client).publish(eq(topic), aryEq(new byte[0]), eq(1), eq(true), isNull());
    }
  }

  @Test
  void cancellationIsPublishedThenClearsTheRetainedMessage() {
    ProviderBrokerPublisher publisher = retainingPublisher(true, true);
    publisher.publish(publisher.prepare(tim(Retention.cancel("cancelled"))).orElseThrow());
    InOrder order = inOrder(client);
    order.verify(client).publish("TIM/unsigned/J2735/9/x", UNSIGNED, 1, false, 600L);
    order.verify(client).publish(eq("TIM/unsigned/J2735/9/x"), aryEq(new byte[0]), eq(1),
        eq(true), isNull());
    assertEquals(1, registry.get("mec-deposit.provider.mqtt.cleared").tag("reason", "cancelled")
        .counter().count());
  }

  @Test
  void clearPublishesOnlyAnEmptyRetainedMessage() {
    ProviderBrokerPublisher publisher = retainingPublisher(true, true);
    BrokerPublishPayload payload =
        publisher.prepare(tim(Retention.clear("requested"))).orElseThrow();
    assertEquals(0, payload.payload().length);
    publisher.publish(payload);
    verify(client).publish(eq("TIM/unsigned/J2735/9/x"), aryEq(new byte[0]), eq(1), eq(true),
        isNull());
    assertEquals(1, registry.get("mec-deposit.provider.mqtt.cleared").tag("reason", "requested")
        .counter().count());
  }

  @Test
  void eachTimGetsItsOwnTopicFromItsPacketId() {
    when(client.isMqttV5()).thenReturn(true);
    ProviderBrokerPublisher publisher = new ProviderBrokerPublisher("av", Map.of("TIM",
        new MessageTopic("TIM", "TIM/unsigned/J2735/@/packetId", "UNSIGNED_UPER", "BINARY", null,
            1, true, 600L)), client, registry);
    byte[] tim = HexFormat.of().parseHex("001f0b" + "200" + "0102030405060708FF" + "0");
    DepositMessage message = new DepositMessage(EtxMessageType.TIM, tim, Instant.now(), null,
        null, List.of(MessageTarget.in("9x")), Set::of, Retention.retain(60L));
    assertEquals(Set.of("TIM/unsigned/J2735/9/x/0102030405060708FF"),
        publisher.prepare(message).orElseThrow().topics());
    assertEquals(Set.of("TIM/unsigned/J2735/9/x/0102030405060708FF"),
        publisher.prepare(new DepositMessage(EtxMessageType.TIM, tim, Instant.now(), null, null,
            List.of(MessageTarget.in("9x")), Set::of, Retention.clear("requested")))
            .orElseThrow().topics());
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
