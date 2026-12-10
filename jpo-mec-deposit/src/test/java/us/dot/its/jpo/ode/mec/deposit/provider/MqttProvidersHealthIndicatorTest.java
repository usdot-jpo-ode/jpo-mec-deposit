package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.ProviderBrokerPublisher;

class MqttProvidersHealthIndicatorTest {

  @Test
  void disconnectedProviderIsShownButDoesNotFailTheHealthCheck() {
    var registry = new SimpleMeterRegistry();
    var publisher = new ProviderBrokerPublisher("av",
        Map.of("MAP", new MessageTopic("MAP", "t", "UNSIGNED_UPER", "BINARY", null)),
        mock(ProviderMqttClient.class), registry);
    Health health = new MqttProvidersHealthIndicator(
        new MultiBrokerPublishService(List.of(publisher), registry), null).health();

    assertEquals(Status.UP, health.getStatus());
    assertEquals(Map.of("av", Map.of("connected", false, "publishTopics", 1)),
        health.getDetails());
  }
}
