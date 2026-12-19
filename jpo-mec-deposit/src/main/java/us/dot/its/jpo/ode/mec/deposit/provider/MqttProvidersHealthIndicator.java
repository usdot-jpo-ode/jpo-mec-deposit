package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.integration.mqtt.core.ClientManager;
import org.springframework.stereotype.Component;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.ProviderBrokerPublisher;

/**
 * Shows each provider's connection state. Informational only: always UP, so a broker being down
 * doesn't restart the container.
 */
@Component("mqttProvidersHealthIndicator")
@RequiredArgsConstructor
public class MqttProvidersHealthIndicator implements HealthIndicator {
  private final MultiBrokerPublishService publishService;
  private final ObjectProvider<ClientManager<IMqttAsyncClient, MqttConnectOptions>> etxManager;

  @Override
  public Health health() {
    Health.Builder health = Health.up();
    for (BrokerPublisher publisher : publishService.getPublishers()) {
      if (publisher instanceof ProviderBrokerPublisher provider) {
        health.withDetail(provider.provider(), Map.of("connected", provider.isConnected(),
            "publishTopics", provider.topicCount()));
      } else {
        // Only ETX is not a ProviderBrokerPublisher.
        health.withDetail(publisher.provider(), Map.of("connected", etxConnected()));
      }
    }
    return health.build();
  }

  private boolean etxConnected() {
    ClientManager<IMqttAsyncClient, MqttConnectOptions> manager = etxManager.getIfAvailable();
    IMqttAsyncClient client = manager == null ? null : manager.getClient();
    return client != null && client.isConnected();
  }
}
