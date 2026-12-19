package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;

/**
 * A message to publish, before any provider's topics and payload format are applied.
 *
 * @param message ASN.1 bytes as received
 * @param latitude position for payload formats that carry one; null if the message has no single
 *        position
 * @param longitude see {@code latitude}
 * @param targets what the topics are built from; unused for ETX
 * @param etxTopics builds the ETX topics, which the API doesn't provide
 * @param retention whether to retain the message, or clear a retained one
 */
public record DepositMessage(EtxMessageType type, byte[] message, Instant depositedAt,
    @Nullable Double latitude, @Nullable Double longitude, List<MessageTarget> targets,
    Supplier<Set<String>> etxTopics, Retention retention) {

  /** A message that isn't retained. */
  public DepositMessage(EtxMessageType type, byte[] message, Instant depositedAt,
      @Nullable Double latitude, @Nullable Double longitude, List<MessageTarget> targets,
      Supplier<Set<String>> etxTopics) {
    this(type, message, depositedAt, latitude, longitude, targets, etxTopics, Retention.NONE);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    DepositMessage other = (DepositMessage) o;
    return type == other.type
        && Arrays.equals(message, other.message)
        && Objects.equals(depositedAt, other.depositedAt)
        && Objects.equals(latitude, other.latitude)
        && Objects.equals(longitude, other.longitude)
        && Objects.equals(targets, other.targets)
        && Objects.equals(etxTopics, other.etxTopics)
        && Objects.equals(retention, other.retention);
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(type, depositedAt, latitude, longitude, targets, etxTopics,
        retention);
    return 31 * result + Arrays.hashCode(message);
  }

  @Override
  public String toString() {
    return "DepositMessage[type=" + type + ", message="
        + (message == null ? "null" : message.length + " bytes")
        + ", depositedAt=" + depositedAt + ", latitude=" + latitude
        + ", longitude=" + longitude + ", targets=" + targets
        + ", retention=" + retention + "]";
  }
}
