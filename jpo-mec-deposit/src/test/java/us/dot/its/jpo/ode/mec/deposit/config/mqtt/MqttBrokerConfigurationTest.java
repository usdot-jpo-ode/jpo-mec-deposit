package us.dot.its.jpo.ode.mec.deposit.config.mqtt;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.provider.MqttProvidersProperties;

class MqttBrokerConfigurationTest {
  private static LoadedProvider provider(String key, String version) {
    return new LoadedProvider(key, "tcp://h:1883", null, null, Map.of(), version);
  }

  @Test
  void mqttVersionComesFromTheApi() {
    MqttProvidersProperties properties = new MqttProvidersProperties();
    properties.setV5Providers(List.of("av"));
    assertTrue(MqttBrokerConfiguration.usesMqttV5(provider("nmi", "V5"), properties));
    assertFalse(MqttBrokerConfiguration.usesMqttV5(provider("av", "V3_1_1"), properties));
  }

  @Test
  void mqttV5ProvidersIsUsedWhenTheApiServesNoVersion() {
    MqttProvidersProperties properties = new MqttProvidersProperties();
    properties.setV5Providers(List.of("av"));
    assertTrue(MqttBrokerConfiguration.usesMqttV5(provider("av", null), properties));
    assertFalse(MqttBrokerConfiguration.usesMqttV5(provider("nmi", null), properties));
  }
}
