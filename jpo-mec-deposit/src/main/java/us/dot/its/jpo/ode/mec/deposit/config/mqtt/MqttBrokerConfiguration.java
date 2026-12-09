package us.dot.its.jpo.ode.mec.deposit.config.mqtt;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.mqtt.core.ClientManager;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.mb.mqtt.MbMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse.Geohash;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.provider.MqttProvidersProperties;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderMqttClient;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderRegistry;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxBrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MultiBrokerPublishService;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.ProviderBrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.utils.MessageTypeDetector;

/**
 * Creates the publishers for the providers loaded at startup, plus the locally configured MB
 * broker.
 */
@Slf4j
@Configuration
public class MqttBrokerConfiguration {
  private static final String MB = "mb";

  /** ETX MQTT settings. */
  @Bean
  @ConfigurationProperties("mec-deposit.etx.mqtt-brokers.etx.mqtt")
  public EtxMqttProperties etxMqttProperties() {
    return new EtxMqttProperties();
  }

  /** MB MQTT settings. */
  @Bean
  @ConfigurationProperties("mec-deposit.etx.mqtt-brokers.mb.mqtt")
  public MbMqttProperties mbMqttProperties() {
    return new MbMqttProperties();
  }

  /** Publishes to every active provider. */
  @Bean(destroyMethod = "close")
  public MultiBrokerPublishService multiBrokerPublishService(ProviderRegistry providerRegistry,
      MqttProvidersProperties providersProperties,
      ObjectProvider<EtxMqttPublishService> etxMqttPublishService,
      ObjectProvider<ClientManager<IMqttAsyncClient, MqttConnectOptions>> etxManager,
      EtxMqttProperties etxMqttProperties, MbMqttProperties mbMqttProperties,
      MeterRegistry meterRegistry) {
    List<BrokerPublisher> publishers = new ArrayList<>();
    for (LoadedProvider provider : providerRegistry.getProviders()) {
      if (provider.isEtx()) {
        ClientManager<IMqttAsyncClient, MqttConnectOptions> manager = etxManager.getObject();
        publishers.add(
            new EtxBrokerPublisher(etxMqttPublishService.getObject(), etxMqttProperties, () -> {
              IMqttAsyncClient client = manager.getClient();
              return client != null && client.isConnected();
            }));
      } else {
        add(publishers, provider.publishTopics(), settings(provider, providersProperties),
            meterRegistry);
      }
    }
    if (mbMqttProperties.isEnabled()) {
      publishers.removeIf(publisher -> publisher.provider().equals(MB));
      add(publishers, mbTopics(mbMqttProperties.getPrecision()), settings(mbMqttProperties),
          meterRegistry);
    }
    return new MultiBrokerPublishService(publishers, meterRegistry);
  }

  private static void add(List<BrokerPublisher> publishers, Map<String, MessageTopic> topics,
      ProviderMqttClient.Settings settings, MeterRegistry meterRegistry) {
    try {
      publishers.add(new ProviderBrokerPublisher(settings.provider(), topics,
          new ProviderMqttClient(settings, meterRegistry), meterRegistry));
    } catch (IllegalStateException e) {
      log.error("MQTT provider '{}' will not be published to", settings.provider(), e);
    }
  }

  private static ProviderMqttClient.Settings settings(LoadedProvider provider,
      MqttProvidersProperties properties) {
    return ProviderMqttClient.Settings.builder().provider(provider.key())
        .brokerUri(provider.brokerUri())
        .clientId(properties.getClientIdPrefix() + "-" + provider.key())
        .username(provider.username()).password(provider.password()).qos(properties.getQos())
        .publishRate(properties.getPublishRate())
        .circuitBreakerFailureThreshold(properties.getCircuitBreakerFailureThreshold())
        .mqttV5(usesMqttV5(provider, properties)).build();
  }

  private static ProviderMqttClient.Settings settings(MbMqttProperties mb) {
    // Paho names these schemes tcp and ssl.
    String uri = mb.getBrokerUri().replaceFirst("^mqtt://", "tcp://")
        .replaceFirst("^mqtts://", "ssl://");
    return ProviderMqttClient.Settings.builder().provider(MB).brokerUri(uri)
        .clientId(mb.getClientId()).username(mb.getUsername()).password(mb.getPassword())
        .qos(mb.getQos()).publishRate(mb.getMaxMessagesPerSecond())
        .circuitBreakerFailureThreshold(mb.getCircuitBreakerFailureThreshold()).build();
  }

  /** The API's MQTT version; {@code MQTT_V5_PROVIDERS} only if the API serves none. */
  static boolean usesMqttV5(LoadedProvider provider, MqttProvidersProperties properties) {
    if (provider.mqttVersion() != null) {
      return "V5".equalsIgnoreCase(provider.mqttVersion());
    }
    return properties.getV5Providers().contains(provider.key());
  }

  /** MB isn't an API provider; its topics are {@code v1/g32/<geohash>/<message ID>}. */
  static Map<String, MessageTopic> mbTopics(int precision) {
    Map<String, MessageTopic> topics = new LinkedHashMap<>();
    for (EtxMessageType type : EtxMessageType.values()) {
      String messageId = MessageTypeDetector.getDsrcMsgIdForMessageType(type);
      if (messageId != null) {
        topics.put(type.name(), new MessageTopic(type.name(), "v1/g32/@/" + messageId,
            "UNSIGNED_UPER", "BINARY", new Geohash("@", precision)));
      }
    }
    return topics;
  }
}
