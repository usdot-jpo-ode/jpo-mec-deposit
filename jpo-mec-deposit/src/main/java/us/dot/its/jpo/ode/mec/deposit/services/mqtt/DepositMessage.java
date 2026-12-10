package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.time.Instant;
import java.util.List;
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
}
