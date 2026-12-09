package us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt;

import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.BrokerPublisher;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.DepositMessage;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.Retention;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttProtobufBuilder;

/**
 * Publishes to ETX, whose topics are built in code and whose connection needs registration.
 */
public class EtxBrokerPublisher implements BrokerPublisher {
  private final EtxMqttPublishService etxMqttPublishService;
  private final EtxMqttProperties mqttProperties;
  private final BooleanSupplier connected;

  /**
   * Creates the publisher.
   */
  public EtxBrokerPublisher(EtxMqttPublishService etxMqttPublishService,
      EtxMqttProperties mqttProperties) {
    this(etxMqttPublishService, mqttProperties, () -> true);
  }

  /**
   * Creates the publisher.
   *
   * @param connected whether the ETX client is connected
   */
  public EtxBrokerPublisher(EtxMqttPublishService etxMqttPublishService,
      EtxMqttProperties mqttProperties, BooleanSupplier connected) {
    this.etxMqttPublishService = etxMqttPublishService;
    this.mqttProperties = mqttProperties;
    this.connected = connected;
  }

  @Override
  public String provider() {
    return LoadedProvider.ETX;
  }

  @Override
  public Optional<BrokerPublishPayload> prepare(DepositMessage message) {
    if (message.retention().mode() == Retention.Mode.CLEAR) {
      // Nothing is retained on ETX.
      return Optional.empty();
    }
    byte[] payload = EtxMqttProtobufBuilder.toEtxMqttWirePayload(message.message(),
        mqttProperties.getMessageFormat(), message.depositedAt(), message.latitude(),
        message.longitude());
    return Optional.of(new BrokerPublishPayload(message.etxTopics().get(), payload));
  }

  /** Always publishes without retain: ETX isn't sent retained messages. */
  @Override
  public Set<String> publish(BrokerPublishPayload payload) {
    if (!connected.getAsBoolean()) {
      throw new MessageNotSentException("disconnected");
    }
    return BrokerPublisher.publishEach(payload.topics(),
        topic -> etxMqttPublishService.publishAsn1Bytes(topic, payload.payload(), false));
  }
}
