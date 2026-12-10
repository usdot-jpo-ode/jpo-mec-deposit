package us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt;

import java.util.Optional;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.DepositMessage;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttProtobufBuilder;

/**
 * Publishes to ETX, whose topics are built in code and whose connection needs registration.
 */
public class EtxBrokerPublisher implements BrokerPublisher {
  private final EtxMqttPublishService etxMqttPublishService;
  private final EtxMqttProperties mqttProperties;

  /**
   * Creates the publisher.
   */
  public EtxBrokerPublisher(EtxMqttPublishService etxMqttPublishService,
      EtxMqttProperties mqttProperties) {
    this.etxMqttPublishService = etxMqttPublishService;
    this.mqttProperties = mqttProperties;
  }

  @Override
  public String provider() {
    return LoadedProvider.ETX;
  }

  @Override
  public Optional<BrokerPublishPayload> prepare(DepositMessage message) {
    byte[] payload = EtxMqttProtobufBuilder.toEtxMqttWirePayload(message.message(),
        mqttProperties.getMessageFormat(), message.depositedAt(), message.latitude(),
        message.longitude());
    return Optional.of(new BrokerPublishPayload(message.etxTopics().get(), payload));
  }

  @Override
  public void publish(BrokerPublishPayload payload, boolean retain) {
    for (String topic : payload.topics()) {
      etxMqttPublishService.publishAsn1Bytes(topic, payload.payload(), retain);
    }
  }
}
