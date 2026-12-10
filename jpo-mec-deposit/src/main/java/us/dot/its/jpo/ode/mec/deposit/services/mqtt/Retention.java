package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import org.springframework.lang.Nullable;

/**
 * Whether a message should be retained on the brokers that allow it, or should clear what they
 * retain. A broker allows it if it uses MQTT 5 and the API marks the message type's publish topic
 * {@code retain}; others get the message without retain, and nothing to clear.
 *
 * @param mode what to do
 * @param secondsLeft for {@link Mode#RETAIN}, how long the message stays relevant; null if unknown
 *        or indefinite, in which case the topic's longest expiry is used
 * @param reason for {@link Mode#CANCEL} and {@link Mode#CLEAR}, the metric tag saying why
 */
public record Retention(Mode mode, @Nullable Long secondsLeft, @Nullable String reason) {

  /** Not retained. */
  public static final Retention NONE = new Retention(Mode.NONE, null, null);

  /** What to do with a message. */
  public enum Mode {
    /** Publish without retain. */
    NONE,
    /** Publish, retained where allowed, with an expiry. */
    RETAIN,
    /** Publish without retain, then clear its topics where retained messages are allowed. */
    CANCEL,
    /** Publish nothing; only clear the topics where retained messages are allowed. */
    CLEAR
  }

  /** Retain for up to {@code secondsLeft} seconds; null if unknown or indefinite. */
  public static Retention retain(@Nullable Long secondsLeft) {
    return new Retention(Mode.RETAIN, secondsLeft, null);
  }

  /** Publish, then clear the retained copy. */
  public static Retention cancel(String reason) {
    return new Retention(Mode.CANCEL, null, reason);
  }

  /** Only clear the retained copy. */
  public static Retention clear(String reason) {
    return new Retention(Mode.CLEAR, null, reason);
  }

  /**
   * The expiry to publish a retained message with: the time left, up to {@code maxSeconds}.
   *
   * @param maxSeconds the topic's {@code messageExpirySeconds}; null for no limit
   * @return the expiry; null if neither is known
   */
  @Nullable
  public Long expirySeconds(@Nullable Long maxSeconds) {
    if (secondsLeft == null) {
      return maxSeconds;
    }
    long left = Math.max(1, secondsLeft);
    return maxSeconds == null ? left : Math.min(left, maxSeconds);
  }
}
