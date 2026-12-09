package us.dot.its.jpo.ode.mec.deposit.provider;

import org.eclipse.paho.client.mqttv3.IMqttActionListener;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/** MQTT 3.1.1 connection. */
final class MqttV3Connection implements MqttConnection {
  private final MqttAsyncClient client;
  private final MqttConnectOptions options = new MqttConnectOptions();
  private final IMqttActionListener deliveryListener;

  MqttV3Connection(ProviderMqttClient.Settings settings, int maxPending, Listener listener)
      throws MqttConnectionException {
    try {
      client =
          new MqttAsyncClient(settings.brokerUri(), settings.clientId(), new MemoryPersistence());
    } catch (MqttException | IllegalArgumentException e) {
      throw new MqttConnectionException(e);
    }
    options.setCleanSession(true);
    options.setConnectionTimeout(CONNECT_TIMEOUT_SECONDS);
    options.setKeepAliveInterval(KEEP_ALIVE_SECONDS);
    options.setMaxInflight(maxPending);
    options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
    options.setAutomaticReconnect(true);
    if (StringUtils.hasText(settings.username())) {
      options.setUserName(settings.username());
    }
    if (StringUtils.hasText(settings.password())) {
      options.setPassword(settings.password().toCharArray());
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
    return client.getPendingDeliveryTokens().length;
  }

  @Override
  public void publish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttConnectionException {
    try {
      client.publish(topic, payload, qos, retain, null, deliveryListener);
    } catch (MqttException e) {
      throw e.getReasonCode() == MqttException.REASON_CODE_MAX_INFLIGHT ? new QueueFullException(e)
          : new MqttConnectionException(e);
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

  private record DeliveryListener(Listener listener) implements IMqttActionListener {
    @Override
    public void onSuccess(IMqttToken token) {
      listener.published();
    }

    @Override
    public void onFailure(IMqttToken token, Throwable cause) {
      listener.failed();
    }
  }

  private record ConnectionCallback(Listener listener) implements MqttCallbackExtended {
    @Override
    public void connectComplete(boolean reconnect, String serverUri) {
      listener.connected(reconnect, serverUri);
    }

    @Override
    public void connectionLost(Throwable cause) {
      listener.connectionLost(cause == null ? null : cause.getMessage());
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
      // Publish-only client.
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
      // Handled by DeliveryListener.
    }
  }
}
