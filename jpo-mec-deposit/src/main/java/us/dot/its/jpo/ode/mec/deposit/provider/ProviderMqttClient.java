package us.dot.its.jpo.ode.mec.deposit.provider;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Publish-only MQTT client for one provider.
 *
 * <p>One Paho client is created and kept until shutdown. This class retries the first connection;
 * after that Paho reconnects by itself. The client is never recreated, so the two can't race.
 *
 * <p>{@link #publish} never blocks: messages over the rate limit are dropped, the rest are handed to
 * a single thread with a bounded queue that drops the oldest first. After repeated failures messages
 * are dropped without trying, until the client reconnects or {@value #CIRCUIT_RETRY_SECONDS} seconds
 * pass. Every drop is counted in {@code mec-deposit.provider.mqtt.dropped}.
 */
@Slf4j
public class ProviderMqttClient implements AutoCloseable {
  private static final int CONNECT_RETRY_SECONDS = 30;
  private static final int CIRCUIT_RETRY_SECONDS = 30;
  private static final int QUEUE_CAPACITY = 200;

  /**
   * Connection and publish settings.
   *
   * @param brokerUri Paho server URI; {@code ssl} and {@code wss} use the JVM's trusted CAs
   */
  @Builder
  public record Settings(String provider, String brokerUri, String clientId,
      @Nullable String username, @Nullable String password, int qos, int publishRate,
      int circuitBreakerFailureThreshold) {

    /** Omits the credentials. */
    @Override
    public String toString() {
      return "Settings[provider=" + provider + ", brokerUri=" + brokerUri + ", clientId="
          + clientId + "]";
    }
  }

  private final Settings settings;
  private final MeterRegistry registry;
  private final MqttClient mqttClient;
  private final AtomicInteger availableTokens;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final ThreadPoolExecutor publishExecutor;

  private final Object circuitLock = new Object();
  private int consecutiveFailures; // guarded by circuitLock
  private volatile boolean circuitOpen;
  private volatile long circuitRetryAtNanos;

  /**
   * Creates the client and starts connecting in the background.
   *
   * @throws IllegalStateException if the broker URI or client ID is invalid
   */
  public ProviderMqttClient(Settings settings, MeterRegistry registry) {
    this.settings = settings;
    this.registry = registry;
    try {
      mqttClient =
          new MqttClient(settings.brokerUri(), settings.clientId(), new MemoryPersistence());
    } catch (MqttException | IllegalArgumentException e) {
      scheduler.shutdownNow();
      throw new IllegalStateException(
          "Cannot create the MQTT client for provider " + settings.provider(), e);
    }
    mqttClient.setTimeToWait(TimeUnit.SECONDS.toMillis(15));
    mqttClient.setCallback(new ConnectionCallback());

    publishExecutor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(QUEUE_CAPACITY), (task, executor) -> {
          if (!executor.isShutdown()) {
            executor.getQueue().poll();
            dropped("queue_full");
            executor.execute(task);
          }
        });
    int rate = Math.max(settings.publishRate(), 1);
    availableTokens = new AtomicInteger(rate);
    scheduler.scheduleAtFixedRate(() -> availableTokens.set(rate), 1, 1, TimeUnit.SECONDS);
    scheduler.execute(this::connect);
  }

  /**
   * Queues a message for publishing.
   */
  public void publish(String topic, byte[] payload, boolean retain) {
    if (circuitOpen && System.nanoTime() - circuitRetryAtNanos < 0) {
      dropped("circuit_open");
      return;
    }
    if (availableTokens.getAndUpdate(current -> current > 0 ? current - 1 : 0) == 0) {
      dropped("rate_limit");
      return;
    }
    publishExecutor.execute(() -> doPublish(topic, payload, retain));
  }

  public boolean isConnected() {
    return mqttClient.isConnected();
  }

  /** Publishes what is queued, then disconnects. */
  @Override
  public void close() {
    scheduler.shutdownNow();
    publishExecutor.shutdown();
    try {
      if (!publishExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
        publishExecutor.shutdownNow();
      }
    } catch (InterruptedException e) {
      publishExecutor.shutdownNow();
      Thread.currentThread().interrupt();
    }
    try {
      if (mqttClient.isConnected()) {
        mqttClient.disconnect(2000);
      }
      // Forced, as close otherwise fails if Paho is reconnecting.
      mqttClient.close(true);
    } catch (MqttException e) {
      log.debug("{} MQTT client did not close cleanly: {}", settings.provider(), e.getMessage());
    }
  }

  private void doPublish(String topic, byte[] payload, boolean retain) {
    if (!mqttClient.isConnected()) {
      dropped("disconnected");
      recordFailure();
      return;
    }
    try {
      MqttMessage message = new MqttMessage(payload);
      message.setQos(settings.qos());
      message.setRetained(retain);
      mqttClient.publish(topic, message);
      closeCircuit();
    } catch (MqttException | IllegalArgumentException e) {
      log.error("{} MQTT publish failed for topic {}: {}", settings.provider(), topic,
          e.getMessage());
      dropped("error");
      recordFailure();
    }
  }

  private void connect() {
    try {
      mqttClient.connect(connectOptions());
    } catch (MqttException e) {
      log.warn("{} MQTT connection to {} failed: {}; retrying in {} s", settings.provider(),
          settings.brokerUri(), e.getMessage(), CONNECT_RETRY_SECONDS);
      if (!scheduler.isShutdown()) {
        scheduler.schedule(this::connect, CONNECT_RETRY_SECONDS, TimeUnit.SECONDS);
      }
    }
  }

  private MqttConnectOptions connectOptions() {
    MqttConnectOptions options = new MqttConnectOptions();
    options.setCleanSession(true);
    options.setConnectionTimeout(10);
    options.setKeepAliveInterval(30);
    options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
    options.setAutomaticReconnect(true);
    if (StringUtils.hasText(settings.username())) {
      options.setUserName(settings.username());
    }
    if (StringUtils.hasText(settings.password())) {
      options.setPassword(settings.password().toCharArray());
    }
    return options;
  }

  private void recordFailure() {
    synchronized (circuitLock) {
      consecutiveFailures++;
      if (consecutiveFailures >= Math.max(settings.circuitBreakerFailureThreshold(), 1)) {
        if (!circuitOpen) {
          log.warn("Pausing {} MQTT publishing after {} consecutive failures",
              settings.provider(), consecutiveFailures);
        }
        circuitRetryAtNanos =
            System.nanoTime() + TimeUnit.SECONDS.toNanos(CIRCUIT_RETRY_SECONDS);
        circuitOpen = true;
      }
    }
  }

  private void closeCircuit() {
    synchronized (circuitLock) {
      consecutiveFailures = 0;
      if (circuitOpen) {
        circuitOpen = false;
        log.info("Resuming {} MQTT publishing", settings.provider());
      }
    }
  }

  private void dropped(String reason) {
    Counter.builder("mec-deposit.provider.mqtt.dropped")
        .description("Messages not published to a provider").tag("provider", settings.provider())
        .tag("reason", reason).register(registry).increment();
  }

  private final class ConnectionCallback implements MqttCallbackExtended {
    @Override
    public void connectComplete(boolean reconnect, String serverUri) {
      log.info("{} MQTT {} to {} (clientId={})", settings.provider(),
          reconnect ? "reconnected" : "connected", serverUri, settings.clientId());
      closeCircuit();
    }

    @Override
    public void connectionLost(Throwable cause) {
      log.warn("{} MQTT connection lost: {}; reconnecting", settings.provider(),
          cause == null ? "unknown cause" : cause.getMessage());
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) {
      // Publish-only client.
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
      // Not tracked.
    }
  }
}
