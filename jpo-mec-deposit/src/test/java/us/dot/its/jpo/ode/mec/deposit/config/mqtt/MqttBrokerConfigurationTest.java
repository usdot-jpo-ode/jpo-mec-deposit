package us.dot.its.jpo.ode.mec.deposit.config.mqtt;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.integration.mqtt.core.ClientManager;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.mb.mqtt.MbMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;
import us.dot.its.jpo.ode.mec.deposit.provider.MqttProvidersProperties;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderRegistry;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;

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

  @Test
  void beanFactoriesReturnPropertiesInstances() {
    MqttBrokerConfiguration config = new MqttBrokerConfiguration();
    assertNotNull(config.etxMqttProperties());
    assertNotNull(config.mbMqttProperties());
  }

  @Test
  void mbTopicsIncludesDsrcMessageTypesWithGeohashPrecision() {
    Map<String, MessageTopic> topics = MqttBrokerConfiguration.mbTopics(6);
    assertFalse(topics.isEmpty());
    MessageTopic bsm = topics.get("BSM");
    assertNotNull(bsm);
    assertEquals("v1/g32/@/20", bsm.topic());
    assertEquals(6, bsm.geohash().publishPrecision());
  }

  @Test
  @SuppressWarnings("unchecked")
  void multiBrokerPublishServiceWiresEtxProvidersAndMbAndSkipsInvalidUri() {
    ProviderRegistry registry = mock(ProviderRegistry.class);
    LoadedProvider etx = new LoadedProvider(
        LoadedProvider.ETX, "tcp://localhost:1883", null, null, Map.of(), null);
    LoadedProvider good = new LoadedProvider(
        "av", "tcp://127.0.0.1:1", "user", "pass", Map.of(), "V5");
    LoadedProvider bad = new LoadedProvider(
        "broken", "not-a-valid-uri", null, null, Map.of(), null);
    LoadedProvider apiMb = mock(LoadedProvider.class);
    when(apiMb.key()).thenReturn("mb");
    when(registry.getProviders()).thenReturn(List.of(etx, good, bad, apiMb));

    ObjectProvider<EtxMqttPublishService> etxProvider = mock(ObjectProvider.class);
    EtxMqttPublishService etxPublishService = mock(EtxMqttPublishService.class);
    when(etxProvider.getObject()).thenReturn(etxPublishService);
    ClientManager<IMqttAsyncClient, MqttConnectOptions> etxManager = mock(ClientManager.class);
    IMqttAsyncClient etxClient = mock(IMqttAsyncClient.class);
    when(etxManager.getClient()).thenReturn(null, etxClient);
    when(etxClient.isConnected()).thenReturn(true);
    ObjectProvider<ClientManager<IMqttAsyncClient, MqttConnectOptions>> etxManagerProvider =
        mock(ObjectProvider.class);
    when(etxManagerProvider.getObject()).thenReturn(etxManager);

    MbMqttProperties mb = new MbMqttProperties();
    mb.setEnabled(true);
    mb.setBrokerUri("mqtt://127.0.0.1:1");
    mb.setClientId("mb-test");
    mb.setPrecision(5);

    MqttBrokerConfiguration config = new MqttBrokerConfiguration();
    MultiBrokerPublishService service = config.multiBrokerPublishService(
        registry, new MqttProvidersProperties(), etxProvider, etxManagerProvider,
        new EtxMqttProperties(), mb, new SimpleMeterRegistry());

    try {
      verify(apiMb, never()).brokerUri();
      assertEquals(3, service.getPublishers().size());
      BrokerPublishPayload payload = new BrokerPublishPayload(Set.of("t"), new byte[] {1});
      BrokerPublisher publisher = service.getPublishers().get(0);
      assertThrows(MessageNotSentException.class, () -> publisher.publish(payload, false));
      assertEquals(Set.of("t"), publisher.publish(payload, false));
    } finally {
      service.close();
    }
  }
}
