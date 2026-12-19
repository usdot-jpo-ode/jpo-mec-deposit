package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import java.util.Set;
import lombok.Getter;

/**
 * Publishing to the only provider failed.
 */
@Getter
public class MqttFanoutException extends RuntimeException {
  private final String provider;
  /** The topics that were attempted. */
  private final transient Set<String> topics;

  /**
   * Creates the exception with the cause's message.
   */
  public MqttFanoutException(String provider, Set<String> topics, Exception cause) {
    super(cause.getMessage(), cause);
    this.provider = provider;
    this.topics = topics;
  }
}
