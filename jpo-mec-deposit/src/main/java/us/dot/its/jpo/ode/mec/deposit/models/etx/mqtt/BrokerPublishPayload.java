package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Set;
import org.springframework.lang.Nullable;

/**
 * What to publish to one provider: the same payload on each topic.
 *
 * @param qos QoS to publish with; null for the provider's default
 */
public record BrokerPublishPayload(Set<String> topics, byte[] payload, @Nullable Integer qos) {

  /** A payload published at the provider's default QoS. */
  public BrokerPublishPayload(Set<String> topics, byte[] payload) {
    this(topics, payload, null);
  }
}
