package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

/**
 * Stops the process with a status code. A non-zero code lets Docker restart the container when the
 * restart policy is {@code on-failure}.
 */
@FunctionalInterface
public interface ApplicationTerminator {
  /**
   * Stops the application.
   *
   * @param statusCode process exit status
   */
  void exit(int statusCode);
}
