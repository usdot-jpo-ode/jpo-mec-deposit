package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.function.Consumer;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Shared lifecycle and exception translation for Paho MQTT 3.1.1 and MQTT 5 connections.
 *
 * @param <E> protocol-specific checked exception type thrown by the Paho client
 */
abstract class AbstractMqttConnection<E extends Exception> implements MqttConnection {

  @FunctionalInterface
  interface ClientAction<E extends Exception> {
    void run() throws E;
  }

  @FunctionalInterface
  interface ClientFactory<T, E extends Exception> {
    T create() throws E;
  }

  static <T, E extends Exception> T createClient(ClientFactory<T, E> factory)
      throws MqttConnectionException {
    try {
      return factory.create();
    } catch (Exception e) {
      throw new MqttConnectionException(e);
    }
  }

  static void applyCredentials(
      ProviderMqttClient.Settings settings,
      Consumer<String> setUsername,
      Consumer<String> setPassword) {
    if (StringUtils.hasText(settings.username())) {
      setUsername.accept(settings.username());
    }
    if (StringUtils.hasText(settings.password())) {
      setPassword.accept(settings.password());
    }
  }

  private void run(ClientAction<E> action) throws MqttConnectionException {
    try {
      action.run();
    } catch (Exception e) {
      throw new MqttConnectionException(e);
    }
  }

  @Override
  public final void connect() throws MqttConnectionException {
    run(this::doConnect);
  }

  @Override
  public final void publish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws MqttConnectionException {
    try {
      doPublish(topic, payload, qos, retain, expirySeconds);
    } catch (Exception e) {
      throw isQueueFull(e) ? new QueueFullException(e) : new MqttConnectionException(e);
    }
  }

  @Override
  public final void close() throws MqttConnectionException {
    run(() -> {
      if (isConnected()) {
        doDisconnect();
      }
      // Forced, as close otherwise fails if Paho is reconnecting.
      doClose();
    });
  }

  protected abstract void doConnect() throws E;

  protected abstract void doPublish(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) throws E;

  protected abstract boolean isQueueFull(Exception e);

  protected abstract void doDisconnect() throws E;

  protected abstract void doClose() throws E;
}
