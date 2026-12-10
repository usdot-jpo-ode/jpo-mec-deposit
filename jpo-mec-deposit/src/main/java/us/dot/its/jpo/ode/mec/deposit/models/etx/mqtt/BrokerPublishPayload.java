package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Set;
import org.springframework.lang.Nullable;

/**
 * What to publish to one provider: the same payload on each topic.
 *
 * @param qos QoS to publish with; null for the provider's default
 * @param retain whether to publish retained
 * @param expirySeconds MQTT 5 message expiry; null for none
 * @param clearAfter whether to clear each topic's retained message after publishing
 * @param reason why the topics are cleared, for metrics; null if they aren't
 */
public record BrokerPublishPayload(Set<String> topics, byte[] payload, @Nullable Integer qos,
    boolean retain, @Nullable Long expirySeconds, boolean clearAfter, @Nullable String reason) {

  /** A payload published without retain at the provider's default QoS. */
  public BrokerPublishPayload(Set<String> topics, byte[] payload) {
    this(topics, payload, null, false, null, false, null);
  }
}
