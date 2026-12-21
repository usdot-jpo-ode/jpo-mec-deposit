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

/** MQTT 5 connection. */
final class MqttV5Connection extends AbstractMqttConnection<MqttException> {
  /** Reason codes from here up are errors. */
  private static final int FIRST_ERROR_CODE = 0x80;

  private final MqttAsyncClient client;
  private final MqttConnectionOptions options = new MqttConnectionOptions();
  private final MqttActionListener deliveryListener;

  MqttV5Connection(ProviderMqttClient.Settings settings, Listener listener)
      throws MqttConnectionException {
    this(createClient(() -> new MqttAsyncClient(
        settings.brokerUri(), settings.clientId(), new MemoryPersistence())),
        settings, listener);
  }

  MqttV5Connection(MqttAsyncClient client, ProviderMqttClient.Settings settings,
      Listener listener) {
    this.client = client;
    deliveryListener = new DeliveryListener(listener);
    options.setCleanStart(true);
    options.setAutomaticReconnect(true);
    options.setConnectionTimeout(CONNECT_TIMEOUT_SECONDS);
    options.setKeepAliveInterval(KEEP_ALIVE_SECONDS);
    applyCredentials(
        settings,
        options::setUserName,
        p -> options.setPassword(p.getBytes(StandardCharsets.UTF_8)));
    client.setCallback(new ConnectionCallback(listener));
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
  protected boolean isQueueFull(Exception e) {
    return e instanceof MqttException me
        && me.getReasonCode() == MqttClientException.REASON_CODE_MAX_INFLIGHT;
  }

  @Override
  protected void doConnect() throws MqttException {
    client.connect(options).waitForCompletion(CONNECT_WAIT_MS);
  }

  @Override
  protected void doPublish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttException {
    MqttMessage message = new MqttMessage(payload);
    message.setQos(qos);
    message.setRetained(retain);
    if (expirySeconds != null) {
      MqttProperties properties = new MqttProperties();
      properties.setMessageExpiryInterval(expirySeconds);
      message.setProperties(properties);
    }
    client.publish(topic, message, null, deliveryListener);
  }

  @Override
  protected void doDisconnect() throws MqttException {
    client.disconnect(DISCONNECT_QUIESCE_MS).waitForCompletion(DISCONNECT_WAIT_MS);
  }

  @Override
  protected void doClose() throws MqttException {
    client.close(true);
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
