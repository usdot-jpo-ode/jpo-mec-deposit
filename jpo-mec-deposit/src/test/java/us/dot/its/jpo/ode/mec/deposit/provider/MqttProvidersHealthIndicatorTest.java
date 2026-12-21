package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.core.io.FileSystemResource;
import org.springframework.integration.mqtt.core.ClientManager;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.ProviderBrokerPublisher;

class MqttProvidersHealthIndicatorTest {

  @Test
  void managementDetailsAreHiddenByDefault() {
    var yaml = new YamlPropertiesFactoryBean();
    yaml.setResources(new FileSystemResource("src/main/resources/application.yaml"));
    assertEquals("never", yaml.getObject().getProperty("management.endpoint.health.show-details"));
  }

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

  @Test
  @SuppressWarnings("unchecked")
  void etxPublisherReflectsClientManagerConnectionState() {
    var registry = new SimpleMeterRegistry();
    BrokerPublisher etx = mock(BrokerPublisher.class);
    when(etx.provider()).thenReturn("etx");
    var service = new MultiBrokerPublishService(List.of(etx), registry);

    ObjectProvider<ClientManager<IMqttAsyncClient, MqttConnectOptions>> etxManager =
        mock(ObjectProvider.class);
    var indicator = new MqttProvidersHealthIndicator(service, etxManager);

    when(etxManager.getIfAvailable()).thenReturn(null);
    assertEquals(Map.of("etx", Map.of("connected", false)), indicator.health().getDetails());

    ClientManager<IMqttAsyncClient, MqttConnectOptions> manager = mock(ClientManager.class);
    when(etxManager.getIfAvailable()).thenReturn(manager);
    when(manager.getClient()).thenReturn(null);
    assertEquals(Map.of("etx", Map.of("connected", false)), indicator.health().getDetails());

    IMqttAsyncClient client = mock(IMqttAsyncClient.class);
    when(manager.getClient()).thenReturn(client);
    when(client.isConnected()).thenReturn(false, true);
    assertEquals(Map.of("etx", Map.of("connected", false)), indicator.health().getDetails());
    assertEquals(Map.of("etx", Map.of("connected", true)), indicator.health().getDetails());
  }
}
