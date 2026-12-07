package us.dot.its.jpo.ode.mec.deposit.provider;

/**
 * A message was dropped before it was sent, for example because of a rate limit. This is expected
 * under load or during an outage, so it has no stack trace.
 */
public class MessageNotSentException extends RuntimeException {
  /** Creates the exception with the reason. */
  public MessageNotSentException(String reason) {
    super(reason, null, false, false);
  }
}
