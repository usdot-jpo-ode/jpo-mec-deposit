package us.dot.its.jpo.ode.mec.deposit.services.av.mqtt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.ode.mec.deposit.models.av.mqtt.AvMqttProperties;

class AvMqttPublishServiceTest {
  private static final String BROKER_URI = "ssl://localhost:8883";

  @Test
  void sendsConfiguredCredentials() {
    AvMqttProperties properties = new AvMqttProperties();
    properties.setUsername("av-publisher");
    properties.setPassword(" secret ");

    MqttConnectOptions options = AvMqttPublishService.buildConnectOptions(BROKER_URI, properties);

    assertEquals("av-publisher", options.getUserName());
    assertArrayEquals(" secret ".toCharArray(), options.getPassword());
  }

  @Test
  void leavesCredentialsUnsetForAnonymousConnections() {
    AvMqttProperties properties = new AvMqttProperties();
    properties.setUsername("");
    properties.setPassword("");

    MqttConnectOptions options = AvMqttPublishService.buildConnectOptions(BROKER_URI, properties);

    assertNull(options.getUserName());
    assertNull(options.getPassword());
  }
}
