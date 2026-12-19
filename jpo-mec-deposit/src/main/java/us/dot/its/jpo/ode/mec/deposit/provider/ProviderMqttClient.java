package us.dot.its.jpo.ode.mec.deposit.provider;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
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

/**
 * Publish-only MQTT client for one provider.
 *
 * <p>One Paho client is created and kept until shutdown. This class retries the first connection;
 * after that Paho reconnects by itself. The client is never recreated, so the two can't race.
 *
 * <p>{@link #publish} never blocks. It throws if the client is disconnected, over the rate limit or
 * has too many messages waiting. After repeated failures messages are dropped without trying, until
 * the client reconnects or {@value #CIRCUIT_RETRY_SECONDS} seconds pass. Every drop is counted in
 * {@code mec-deposit.provider.mqtt.dropped}, and drops are logged once a minute.
 */
@Slf4j
public class ProviderMqttClient implements AutoCloseable {
  private static final int CONNECT_RETRY_SECONDS = 30;
  private static final int CIRCUIT_RETRY_SECONDS = 30;
  private static final int MAX_PENDING = 200;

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
  private final MqttAsyncClient mqttClient;
  private final AtomicInteger availableTokens;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Map<String, LongAdder> unloggedDrops = new ConcurrentHashMap<>();
  private final IMqttActionListener deliveryListener = new DeliveryListener();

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
          new MqttAsyncClient(settings.brokerUri(), settings.clientId(), new MemoryPersistence());
    } catch (MqttException | IllegalArgumentException e) {
      scheduler.shutdownNow();
      throw new IllegalStateException(
          "Cannot create the MQTT client for provider " + settings.provider(), e);
    }
    mqttClient.setCallback(new ConnectionCallback());

    int rate = Math.max(settings.publishRate(), 1);
    availableTokens = new AtomicInteger(rate);
    scheduler.scheduleAtFixedRate(() -> availableTokens.set(rate), 1, 1, TimeUnit.SECONDS);
    scheduler.scheduleAtFixedRate(this::logDrops, 1, 1, TimeUnit.MINUTES);
    scheduler.execute(this::connect);
  }

  /**
   * Hands a message to the connection for sending. A broker that refuses the message doesn't say
   * so in MQTT 3.1.1, so returning normally doesn't mean the broker accepted it.
   *
   * @throws MessageNotSentException if the message was dropped
   */
  public void publish(String topic, byte[] payload, boolean retain) {
    if (circuitOpen && System.nanoTime() - circuitRetryAtNanos < 0) {
      throw dropped("circuit_open");
    }
    if (!mqttClient.isConnected()) {
      recordFailure();
      throw dropped("disconnected");
    }
    if (availableTokens.getAndUpdate(current -> current > 0 ? current - 1 : 0) == 0) {
      throw dropped("rate_limit");
    }
    if (mqttClient.getPendingDeliveryTokens().length >= MAX_PENDING) {
      throw dropped("max_pending");
    }
    try {
      MqttMessage message = new MqttMessage(payload);
      message.setQos(settings.qos());
      message.setRetained(retain);
      mqttClient.publish(topic, message, null, deliveryListener);
    } catch (MqttException | IllegalArgumentException e) {
      log.error("{} MQTT publish failed for topic {}: {}", settings.provider(), topic,
          e.getMessage());
      recordFailure();
      throw dropped("error");
    }
  }

  public boolean isConnected() {
    return mqttClient.isConnected();
  }

  /** Sends what is waiting, then disconnects. */
  @Override
  public void close() {
    scheduler.shutdownNow();
    try {
      if (mqttClient.isConnected()) {
        mqttClient.disconnect(2000).waitForCompletion(5000);
      }
      // Forced, as close otherwise fails if Paho is reconnecting.
      mqttClient.close(true);
    } catch (MqttException e) {
      log.debug("{} MQTT client did not close cleanly: {}", settings.provider(), e.getMessage());
    }
  }

  private void connect() {
    try {
      mqttClient.connect(connectOptions())
          .waitForCompletion(TimeUnit.SECONDS.toMillis(15));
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
    options.setMaxInflight(MAX_PENDING);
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

  private MessageNotSentException dropped(String reason) {
    Counter.builder("mec-deposit.provider.mqtt.dropped")
        .description("Messages not published to a provider").tag("provider", settings.provider())
        .tag("reason", reason).register(registry).increment();
    unloggedDrops.computeIfAbsent(reason, key -> new LongAdder()).increment();
    return new MessageNotSentException(reason);
  }

  private void logDrops() {
    unloggedDrops.forEach((reason, drops) -> {
      long count = drops.sumThenReset();
      if (count > 0) {
        log.warn("{} MQTT: {} messages not sent in the last minute ({})", settings.provider(),
            count, reason);
      }
    });
  }

  private final class DeliveryListener implements IMqttActionListener {
    @Override
    public void onSuccess(IMqttToken token) {
      closeCircuit();
    }

    @Override
    public void onFailure(IMqttToken token, Throwable cause) {
      dropped("error");
      recordFailure();
    }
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
