package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Arrays;
import java.util.Objects;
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

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    BrokerPublishPayload other = (BrokerPublishPayload) o;
    return Objects.equals(topics, other.topics) && Arrays.equals(payload, other.payload)
        && Objects.equals(qos, other.qos);
  }

  @Override
  public int hashCode() {
    return 31 * Objects.hash(topics, qos) + Arrays.hashCode(payload);
  }

  @Override
  public String toString() {
    return "BrokerPublishPayload[topics=" + topics + ", payload="
        + (payload == null ? "null" : payload.length + " bytes") + ", qos=" + qos + "]";
  }
}
