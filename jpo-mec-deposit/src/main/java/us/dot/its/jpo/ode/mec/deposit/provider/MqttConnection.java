package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.concurrent.TimeUnit;
import org.springframework.lang.Nullable;

/**
 * A connection to a broker. The MQTT versions need different Paho clients, so each has its own
 * implementation.
 */
interface MqttConnection {
  int CONNECT_TIMEOUT_SECONDS = 10;
  int KEEP_ALIVE_SECONDS = 30;
  long CONNECT_WAIT_MS = TimeUnit.SECONDS.toMillis(15);
  long DISCONNECT_QUIESCE_MS = 2000;
  long DISCONNECT_WAIT_MS = 5000;

  /** Connects once, waiting for the result. After that the connection restores itself. */
  void connect() throws MqttConnectionException;

  boolean isConnected();

  /** How many messages are still being sent. */
  int pendingCount();

  /**
   * Sends a message without waiting; the outcome goes to the listener.
   *
   * @param expirySeconds MQTT 5 message expiry; null for none. Ignored by MQTT 3.1.1.
   * @throws QueueFullException if too many messages are still being sent
   */
  void publish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttConnectionException;

  /** Sends what is waiting, then disconnects. */
  void close() throws MqttConnectionException;

  /** Told about connection changes and the outcome of each publish. */
  interface Listener {
    void connected(boolean reconnect, String serverUri);

    void connectionLost(@Nullable String reason);

    void published();

    /** The message could not be sent. */
    void failed();

    /** The broker received the message but refused it. Only reported by MQTT 5 at QoS 1 or 2. */
    void refused(@Nullable String topic, String reason);
  }

  /** An operation failed. */
  class MqttConnectionException extends Exception {
    MqttConnectionException(Exception cause) {
      // Paho's own message says little if it wraps another exception.
      super(cause.getCause() == null ? cause.getMessage() : cause.getCause().toString(), cause);
    }
  }

  /** Too many messages are still being sent. */
  final class QueueFullException extends MqttConnectionException {
    QueueFullException(Exception cause) {
      super(cause);
    }
  }
}
