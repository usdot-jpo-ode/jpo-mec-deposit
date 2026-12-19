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

/** MQTT 3.1.1 connection. */
final class MqttV3Connection extends AbstractMqttConnection<MqttException> {
  private final MqttAsyncClient client;
  private final MqttConnectOptions options = new MqttConnectOptions();
  private final IMqttActionListener deliveryListener;

  MqttV3Connection(ProviderMqttClient.Settings settings, int maxPending, Listener listener)
      throws MqttConnectionException {
    this(createClient(() -> new MqttAsyncClient(
        settings.brokerUri(), settings.clientId(), new MemoryPersistence())),
        settings, maxPending, listener);
  }

  MqttV3Connection(MqttAsyncClient client, ProviderMqttClient.Settings settings, int maxPending,
      Listener listener) {
    this.client = client;
    options.setCleanSession(true);
    options.setConnectionTimeout(CONNECT_TIMEOUT_SECONDS);
    options.setKeepAliveInterval(KEEP_ALIVE_SECONDS);
    options.setMaxInflight(maxPending);
    options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
    options.setAutomaticReconnect(true);
    applyCredentials(settings, options::setUserName, p -> options.setPassword(p.toCharArray()));
    client.setCallback(new ConnectionCallback(listener));
    deliveryListener = new DeliveryListener(listener);
  }

  @Override
  protected void doConnect() throws MqttException {
    client.connect(options).waitForCompletion(CONNECT_WAIT_MS);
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
  protected void doPublish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttException {
    client.publish(topic, payload, qos, retain, null, deliveryListener);
  }

  @Override
  protected boolean isQueueFull(Exception e) {
    return e instanceof MqttException me
        && me.getReasonCode() == MqttException.REASON_CODE_MAX_INFLIGHT;
  }

  @Override
  protected void doDisconnect() throws MqttException {
    client.disconnect(DISCONNECT_QUIESCE_MS).waitForCompletion(DISCONNECT_WAIT_MS);
  }

  @Override
  protected void doClose() throws MqttException {
    client.close(true);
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
