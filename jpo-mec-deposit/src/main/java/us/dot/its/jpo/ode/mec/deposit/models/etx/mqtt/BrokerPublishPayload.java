package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Arrays;
import java.util.Objects;
import java.util.Set;

/**
 * What to publish to one provider: the same payload on each topic.
 */
public record BrokerPublishPayload(Set<String> topics, byte[] payload) {

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    BrokerPublishPayload other = (BrokerPublishPayload) o;
    return Objects.equals(topics, other.topics) && Arrays.equals(payload, other.payload);
  }

  @Override
  public int hashCode() {
    return 31 * Objects.hashCode(topics) + Arrays.hashCode(payload);
  }

  @Override
  public String toString() {
    return "BrokerPublishPayload[topics=" + topics + ", payload="
        + (payload == null ? "null" : payload.length + " bytes") + "]";
  }
}
