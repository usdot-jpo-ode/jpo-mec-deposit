package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.util.Optional;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;

/**
 * Publishes messages to one MQTT provider.
 */
public interface BrokerPublisher extends AutoCloseable {
  /** The provider's key, e.g. {@code av}. */
  String provider();

  /**
   * Works out the topics and payload for a message.
   *
   * @return empty if this provider doesn't take the message
   */
  Optional<BrokerPublishPayload> prepare(DepositMessage message);

  /** Publishes a prepared message. */
  void publish(BrokerPublishPayload payload, boolean retain);

  @Override
  default void close() {
  }
}
