package us.dot.its.jpo.ode.mec.deposit.config.mqtt;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;

class MqttBrokerConfigurationTest {
  private static LoadedProvider provider(String key, String version) {
    return new LoadedProvider(key, "tcp://h:1883", null, null, Map.of(), version);
  }

  @Test
  void mqttVersionComesFromTheApi() {
    assertTrue(MqttBrokerConfiguration.usesMqttV5(provider("nmi", "V5")));
    assertFalse(MqttBrokerConfiguration.usesMqttV5(provider("av", "V3_1_1")));
  }

  @Test
  void providersWithoutAVersionUseMqtt311() {
    assertFalse(MqttBrokerConfiguration.usesMqttV5(provider("av", null)));
  }
}
