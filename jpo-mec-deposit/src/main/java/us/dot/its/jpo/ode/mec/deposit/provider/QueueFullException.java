package us.dot.its.jpo.ode.mec.deposit.provider;

/** Too many messages are still being sent on the MQTT connection. */
final class QueueFullException extends MqttConnectionException {
  QueueFullException(Exception cause) {
    super(cause);
  }
}
