package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;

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

  /**
   * Publishes a prepared message.
   *
   * @return the topics it was sent to
   * @throws MessageNotSentException if it was dropped for every topic
   */
  Set<String> publish(BrokerPublishPayload payload, boolean retain);

  @Override
  default void close() {
  }

  /**
   * Publishes to each topic, continuing past dropped messages.
   *
   * @return the topics the message was sent to
   * @throws MessageNotSentException if it was dropped for every topic
   */
  static Set<String> publishEach(Set<String> topics, Consumer<String> publish) {
    Set<String> sent = new LinkedHashSet<>();
    MessageNotSentException failure = null;
    for (String topic : topics) {
      try {
        publish.accept(topic);
        sent.add(topic);
      } catch (MessageNotSentException e) {
        failure = e;
      }
    }
    if (sent.isEmpty() && failure != null) {
      throw failure;
    }
    return sent;
  }
}
