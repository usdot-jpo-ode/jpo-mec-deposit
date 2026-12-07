package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;

class MultiBrokerPublishServiceTest {
  private static final DepositMessage MESSAGE = new DepositMessage(EtxMessageType.MAP,
      new byte[] {1}, Instant.now(), null, null, List.of(), Set::of);

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

  private static BrokerPublisher publisher(String provider) {
    BrokerPublisher publisher = mock(BrokerPublisher.class);
    when(publisher.provider()).thenReturn(provider);
    when(publisher.prepare(any())).thenReturn(
        Optional.of(new BrokerPublishPayload(Set.of(provider + "/topic"), new byte[] {1})));
    when(publisher.publish(any(), anyBoolean())).thenReturn(Set.of(provider + "/topic"));
    return publisher;
  }

  private MultiBrokerPublishService service(BrokerPublisher... publishers) {
    return new MultiBrokerPublishService(List.of(publishers), registry);
  }

  @Test
  void oneFailureDoesNotAffectTheOthers() {
    BrokerPublisher etx = publisher("etx");
    BrokerPublisher nmi = publisher("nmi");
    BrokerPublisher av = publisher("av");
    doThrow(new RuntimeException("down")).when(etx).publish(any(), anyBoolean());
    when(nmi.prepare(any())).thenThrow(new RuntimeException("bad"));

    MqttFanoutPublishResult result = service(etx, nmi, av).publish(MESSAGE, p -> true, false);

    assertEquals(Set.of("AV"), result.mqttBrokerTargets());
    assertEquals(Set.of("av/topic"), result.topics());
    assertEquals(1, registry.get("mec-deposit.mqtt.publish").tag("broker", "etx")
        .tag("outcome", "failure").counter().count());
    assertEquals(1, registry.get("mec-deposit.mqtt.publish").tag("broker", "av")
        .tag("outcome", "success").counter().count());
  }

  @Test
  void onlyProviderFailureIsThrownWithItsTopics() {
    BrokerPublisher etx = publisher("etx");
    doThrow(new RuntimeException("down")).when(etx).publish(any(), anyBoolean());
    MultiBrokerPublishService service = service(etx);
    var e = assertThrows(MqttFanoutException.class,
        () -> service.publish(MESSAGE, p -> true, false));
    assertEquals("down", e.getMessage());
    assertEquals(Set.of("etx/topic"), e.getTopics());
  }

  @Test
  void droppedMessageIsNotReportedAsSent() {
    BrokerPublisher av = publisher("av");
    doThrow(new MessageNotSentException("rate_limit")).when(av).publish(any(), anyBoolean());

    MqttFanoutPublishResult result = service(av).publish(MESSAGE, p -> true, false);

    assertTrue(result.mqttBrokerTargets().isEmpty());
    assertEquals(Map.of("AV", "rate_limit"), result.failures());
    assertEquals(1, registry.get("mec-deposit.mqtt.publish").tag("broker", "av")
        .tag("outcome", "failure").counter().count());
  }

  @Test
  void onlySentTopicsAreReported() {
    Set<String> sent = BrokerPublisher.publishEach(Set.of("a", "b"), topic -> {
      if (topic.equals("b")) {
        throw new MessageNotSentException("rate_limit");
      }
    });
    assertEquals(Set.of("a"), sent);
  }

  @Test
  void unwantedProvidersAreSkipped() {
    BrokerPublisher nmi = publisher("nmi");
    BrokerPublisher av = publisher("av");
    MultiBrokerPublishService service = service(nmi, av);
    service.publish(MESSAGE, "nmi"::equals, false);
    verify(nmi).publish(any(), anyBoolean());
    verify(av, never()).publish(any(), anyBoolean());
    assertTrue(service.anyProvider("nmi"::equals));
    assertFalse(service.anyProvider("etx"::equals));
  }

  @Test
  void providerThatDoesNotTakeTheMessageIsSkipped() {
    BrokerPublisher av = publisher("av");
    when(av.prepare(any())).thenReturn(Optional.empty());
    MqttFanoutPublishResult result = service(av).publish(MESSAGE, p -> true, false);
    assertTrue(result.mqttBrokerTargets().isEmpty());
    verify(av, never()).publish(any(), anyBoolean());
  }

  @Test
  void closesEveryPublisher() {
    BrokerPublisher nmi = publisher("nmi");
    BrokerPublisher av = publisher("av");
    service(nmi, av).close();
    verify(nmi).close();
    verify(av).close();
  }
}
