package us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt;

import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.springframework.context.event.EventListener;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.integration.mqtt.event.MqttMessageSentEvent;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.support.ErrorMessage;
import org.springframework.stereotype.Component;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MqttPublishHealthMonitor;

/**
 * Records ETX publish health from the async MQTT handler. Channel handoff is not a success, and
 * handler failures do not propagate to the Kafka caller.
 */
@Slf4j
@Component
public class EtxMqttPublishOutcomeListener {
  private static final long DISCONNECT_LOG_INTERVAL_MS = 5_000L;
  private static final int CLIENT_NOT_CONNECTED = MqttException.REASON_CODE_CLIENT_NOT_CONNECTED;

  private final MqttPublishHealthMonitor healthMonitor;
  private final AtomicLong lastDisconnectLogAtMs = new AtomicLong(0L);

  public EtxMqttPublishOutcomeListener(MqttPublishHealthMonitor healthMonitor) {
    this.healthMonitor = healthMonitor;
  }

  /**
   * Counts a publish that the Paho client accepted. QoS 0 does not emit a later delivery event.
   *
   * @param event async send completion from the ETX outbound handler
   */
  @EventListener
  public void onMqttMessageSent(MqttMessageSentEvent event) {
    healthMonitor.recordSuccess();
  }

  /**
   * Counts an MQTT publish that failed on the outbound executor thread.
   *
   * @param errorMessage integration error channel payload
   */
  @ServiceActivator(inputChannel = "errorChannel")
  public void onIntegrationError(ErrorMessage errorMessage) {
    Throwable payload = errorMessage.getPayload();
    if (!isMqttPublishFailure(payload)) {
      return;
    }
    healthMonitor.recordFailure();
    if (isClientNotConnected(payload)) {
      logDisconnectedOnce(payload);
    }
  }

  private void logDisconnectedOnce(Throwable payload) {
    long now = System.currentTimeMillis();
    long previous = lastDisconnectLogAtMs.get();
    if (now - previous < DISCONNECT_LOG_INTERVAL_MS) {
      return;
    }
    if (lastDisconnectLogAtMs.compareAndSet(previous, now)) {
      log.error("ETX MQTT publish failed because the client is not connected (32104): {}",
          payload.getMessage());
    }
  }

  private static boolean isMqttPublishFailure(Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof MessageHandlingException handling
          && handling.getMessage() != null
          && handling.getMessage().contains("Failed to publish to MQTT")) {
        return true;
      }
      if (current instanceof MqttException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private static boolean isClientNotConnected(Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof MqttException mqtt
          && mqtt.getReasonCode() == CLIENT_NOT_CONNECTED) {
        return true;
      }
      if (current instanceof IllegalStateException illegal
          && illegal.getMessage() != null
          && illegal.getMessage().contains("32104")) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }
}
