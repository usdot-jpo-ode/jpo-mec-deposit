package us.dot.its.jpo.ode.mec.deposit.provider;

/** An MQTT connection operation failed. */
class MqttConnectionException extends Exception {
  MqttConnectionException(Exception cause) {
    // Paho's own message says little if it wraps another exception.
    super(cause.getCause() == null ? cause.getMessage() : cause.getCause().toString(), cause);
  }
}
