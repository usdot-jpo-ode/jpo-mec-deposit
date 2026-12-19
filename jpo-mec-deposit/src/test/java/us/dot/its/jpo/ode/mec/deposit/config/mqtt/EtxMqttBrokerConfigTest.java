package us.dot.its.jpo.ode.mec.deposit.config.mqtt;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.junit.jupiter.api.Test;
import org.springframework.integration.mqtt.core.ClientManager;
import org.springframework.integration.mqtt.outbound.MqttPahoMessageHandler;
import org.springframework.messaging.MessageChannel;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerClient;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerTokenManager;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.RegistrationConfiguration;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderRegistry;

class EtxMqttBrokerConfigTest {

  @Test
  void skipsRegistrationAndCannotStartClientWhenEtxUnavailable() {
    PartnerTokenManager tokenManager = mock(PartnerTokenManager.class);
    final PartnerClient etxApi = mock(PartnerClient.class);
    ProviderRegistry registry = mock(ProviderRegistry.class);
    when(registry.contains(LoadedProvider.ETX)).thenReturn(false);

    EtxMqttProperties mqttProps = new EtxMqttProperties();
    mqttProps.setSubscriptions(new String[] {"topic/a"});
    EtxMqttBrokerConfig config = new EtxMqttBrokerConfig(
        tokenManager, etxApi, mqttProps, new PartnerApiProperties(), registry);

    config.init();
    assertFalse(config.refreshRegistration());
    verifyNoInteractions(tokenManager, etxApi);

    ClientManager<IMqttAsyncClient, MqttConnectOptions> cm = config.clientManager();
    assertFalse(cm.isAutoStartup());
    cm.start();
    assertFalse(cm.isRunning());
    assertNull(cm.getClient());

    MessageChannel channel = config.mqttOutboundChannel();
    MqttPahoMessageHandler handler = config.mqttOutboundMessageHandler(cm);
    assertNotNull(config.mqttInFlow(cm));
    assertNotNull(config.mqttOutFlow(channel, handler));
  }

  @Test
  void initAndRefreshSucceedAndFailWhenEtxAvailable() throws Exception {
    PartnerTokenManager tokenManager = mock(PartnerTokenManager.class);
    final PartnerClient etxApi = mock(PartnerClient.class);
    ProviderRegistry registry = mock(ProviderRegistry.class);
    when(registry.contains(LoadedProvider.ETX)).thenReturn(true);
    when(tokenManager.getValidToken()).thenReturn("tok");

    RegistrationConfiguration valid = new RegistrationConfiguration();
    valid.setEtxMqttUri(URI.create("mqtt://broker.example:8883"));
    when(etxApi.registerClientPartner("tok")).thenReturn(valid);

    EtxMqttBrokerConfig config = new EtxMqttBrokerConfig(
        tokenManager, etxApi, new EtxMqttProperties(), new PartnerApiProperties(), registry);

    config.init();
    assertTrue(config.refreshRegistration());

    when(etxApi.registerClientPartner("tok")).thenReturn(null);
    assertFalse(config.refreshRegistration());
    assertThrows(IllegalStateException.class, config::init);
  }
}
