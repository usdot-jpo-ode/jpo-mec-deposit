package us.dot.its.jpo.ode.mec.deposit.provider;

import java.nio.charset.StandardCharsets;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttActionListener;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClientException;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/** MQTT 5 connection. */
final class MqttV5Connection implements MqttConnection {
  /** Reason codes from here up are errors. */
  private static final int FIRST_ERROR_CODE = 0x80;

  private final MqttAsyncClient client;
  private final MqttConnectionOptions options = new MqttConnectionOptions();
  private final MqttActionListener deliveryListener;

  MqttV5Connection(ProviderMqttClient.Settings settings, Listener listener)
      throws MqttConnectionException {
    try {
      client =
          new MqttAsyncClient(settings.brokerUri(), settings.clientId(), new MemoryPersistence());
    } catch (MqttException | IllegalArgumentException e) {
      throw new MqttConnectionException(e);
    }
    options.setCleanStart(true);
    options.setConnectionTimeout(CONNECT_TIMEOUT_SECONDS);
    options.setKeepAliveInterval(KEEP_ALIVE_SECONDS);
    options.setAutomaticReconnect(true);
    if (StringUtils.hasText(settings.username())) {
      options.setUserName(settings.username());
    }
    if (StringUtils.hasText(settings.password())) {
      options.setPassword(settings.password().getBytes(StandardCharsets.UTF_8));
    }
    client.setCallback(new ConnectionCallback(listener));
    deliveryListener = new DeliveryListener(listener);
  }

  @Override
  public void connect() throws MqttConnectionException {
    try {
      client.connect(options).waitForCompletion(CONNECT_WAIT_MS);
    } catch (MqttException e) {
      throw new MqttConnectionException(e);
    }
  }

  @Override
  public boolean isConnected() {
    return client.isConnected();
  }

  @Override
  public int pendingCount() {
    return client.getPendingTokens().length;
  }

  @Override
  public void publish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttConnectionException {
    MqttMessage message = new MqttMessage(payload);
    message.setQos(qos);
    message.setRetained(retain);
    if (expirySeconds != null) {
      MqttProperties properties = new MqttProperties();
      properties.setMessageExpiryInterval(expirySeconds);
      message.setProperties(properties);
    }
    try {
      client.publish(topic, message, null, deliveryListener);
    } catch (MqttException e) {
      throw e.getReasonCode() == MqttClientException.REASON_CODE_MAX_INFLIGHT
          ? new QueueFullException(e) : new MqttConnectionException(e);
    } catch (IllegalArgumentException e) {
      throw new MqttConnectionException(e);
    }
  }

  @Override
  public void close() throws MqttConnectionException {
    try {
      if (client.isConnected()) {
        client.disconnect(DISCONNECT_QUIESCE_MS).waitForCompletion(DISCONNECT_WAIT_MS);
      }
      // Forced, as close otherwise fails if Paho is reconnecting.
      client.close(true);
    } catch (MqttException e) {
      throw new MqttConnectionException(e);
    }
  }

  private record DeliveryListener(Listener listener) implements MqttActionListener {
    @Override
    public void onSuccess(IMqttToken token) {
      // Paho also calls this when the broker refuses the message.
      int[] codes = token.getReasonCodes();
      int code = codes == null || codes.length == 0 ? 0 : codes[0] & 0xFF;
      if (code < FIRST_ERROR_CODE) {
        listener.published();
        return;
      }
      String[] topics = token.getTopics();
      listener.refused(topics == null || topics.length == 0 ? null : topics[0], describe(code));
    }

    @Override
    public void onFailure(IMqttToken token, Throwable cause) {
      listener.failed();
    }

    private static String describe(int code) {
      return switch (code) {
        case 0x83 -> "refused by the broker";
        case 0x87 -> "not authorized";
        case 0x90 -> "invalid topic";
        case 0x97 -> "quota exceeded";
        case 0x99 -> "invalid payload format";
        default -> String.format("reason code 0x%02X", code);
      };
    }
  }

  private record ConnectionCallback(Listener listener) implements MqttCallback {
    @Override
    public void connectComplete(boolean reconnect, String serverUri) {
      listener.connected(reconnect, serverUri);
    }

    @Override
    public void disconnected(MqttDisconnectResponse response) {
      String reason = response.getReasonString();
      if (reason == null && response.getException() != null) {
        reason = response.getException().getMessage();
      }
      listener.connectionLost(reason == null ? "reason code " + response.getReturnCode() : reason);
    }

    @Override
    public void mqttErrorOccurred(MqttException exception) {
      // A connection that can't continue is also reported to disconnected.
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
      // Publish-only client.
    }

    @Override
    public void deliveryComplete(IMqttToken token) {
      // Handled by DeliveryListener.
    }

    @Override
    public void authPacketArrived(int reasonCode, MqttProperties properties) {
      // Enhanced authentication isn't used.
    }
  }
}
