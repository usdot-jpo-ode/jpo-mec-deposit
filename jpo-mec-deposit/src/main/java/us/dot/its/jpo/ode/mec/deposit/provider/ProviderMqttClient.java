package us.dot.its.jpo.ode.mec.deposit.provider;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.lang.Nullable;

/**
 * Publish-only MQTT client for one provider.
 *
 * <p>One connection is created and kept until shutdown. This class retries the first attempt; after
 * that Paho reconnects by itself. The connection is never recreated, so the two can't race.
 *
 * <p>Publishing does not wait for broker acknowledgement. It throws if the client is disconnected, over the rate limit or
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
   * @param mqttV5 use MQTT 5 instead of 3.1.1
   */
  @Builder
  public record Settings(String provider, String brokerUri, String clientId,
      @Nullable String username, @Nullable String password, int qos, int publishRate,
      int circuitBreakerFailureThreshold, boolean mqttV5) {

    /** Omits the credentials. */
    @Override
    public String toString() {
      return "Settings[provider=" + provider + ", brokerUri=" + brokerUri + ", clientId="
          + clientId + "]";
    }
  }

  private final RetainedWrites retained;
  private final Settings settings;
  private final MeterRegistry registry;
  private final MqttConnection connection;
  private final AtomicInteger availableTokens;
  private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
  private final Map<String, LongAdder> unloggedDrops = new ConcurrentHashMap<>();
  private final Set<String> loggedRefusals = ConcurrentHashMap.newKeySet();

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
      MqttConnection.Listener listener = new ConnectionListener();
      connection = settings.mqttV5() ? new MqttV5Connection(settings, listener)
          : new MqttV3Connection(settings, MAX_PENDING, listener);
    } catch (MqttConnectionException e) {
      scheduler.shutdownNow();
      throw new IllegalStateException(
          "Cannot create the MQTT client for provider " + settings.provider(), e);
    }
    int rate = Math.max(settings.publishRate(), 1);
    availableTokens = new AtomicInteger(rate);
    retained = new RetainedWrites(Clock.systemUTC(),
        (topic, data, qos, expiry) -> send(topic, data, qos, true, expiry),
        () -> registry.counter("mec-deposit.provider.mqtt.retry.discarded",
            "provider", settings.provider()).increment());
    scheduler.scheduleAtFixedRate(() -> {
      availableTokens.set(rate);
      retained.retry();
    }, 1, 1, TimeUnit.SECONDS);
    scheduler.scheduleAtFixedRate(this::logDrops, 1, 1, TimeUnit.MINUTES);
    scheduler.execute(this::connect);
  }

  /**
   * Hands a message to the connection for sending. Returning normally doesn't mean the broker
   * accepted it: only MQTT 5 at QoS 1 or 2 reports refusals, and only later.
   *
   * @throws MessageNotSentException if the message was dropped
   */
  public void publish(String topic, byte[] payload, boolean retain) {
    publish(topic, payload, null, retain, null);
  }

  /**
   * Hands a message to the connection for sending; see {@link #publish(String, byte[], boolean)}.
   *
   * <p>Failed retained MQTT 5 submissions are retried in memory. The caller still sees the
   * original failure, so an enqueued retry is never counted as a successful deposit.
   *
   * @param qos QoS to publish with; null for the provider's default
   * @param expirySeconds MQTT 5 message expiry; null for none. Ignored by MQTT 3.1.1.
   * @throws MessageNotSentException if the message was dropped
   */
  public void publish(String topic, byte[] payload, @Nullable Integer qos, boolean retain,
      @Nullable Long expirySeconds) {
    int effectiveQos = qos == null ? settings.qos() : qos;
    if (retain && settings.mqttV5()) {
      retained.publish(topic, payload, effectiveQos, expirySeconds);
    } else {
      send(topic, payload, effectiveQos, retain, expirySeconds);
    }
  }

  private void send(String topic, byte[] payload, int qos, boolean retain,
      @Nullable Long expirySeconds) {
    if (circuitOpen && System.nanoTime() - circuitRetryAtNanos < 0) {
      throw dropped("circuit_open");
    }
    if (!connection.isConnected()) {
      recordFailure();
      throw dropped("disconnected");
    }
    // Clearing a retained message is exempt: if it were dropped, a cancelled TIM would stay
    // retained until it expires.
    boolean clearsRetained = retain && payload.length == 0;
    if (!clearsRetained
        && availableTokens.getAndUpdate(current -> current > 0 ? current - 1 : 0) == 0) {
      throw dropped("rate_limit");
    }
    if (connection.pendingCount() >= MAX_PENDING) {
      throw dropped("max_pending");
    }
    try {
      connection.publish(topic, payload, qos, retain, expirySeconds);
    } catch (QueueFullException e) {
      // The connection works, so this doesn't count toward pausing.
      throw dropped("queue_full");
    } catch (MqttConnectionException e) {
      log.error("{} MQTT publish failed for topic {}: {}", settings.provider(), topic,
          e.getMessage());
      recordFailure();
      throw dropped("error");
    }
  }

  public boolean isConnected() {
    return connection.isConnected();
  }

  /** Whether the client uses MQTT 5, which retained messages need for their expiry. */
  public boolean isMqttV5() {
    return settings.mqttV5();
  }

  /** Sends what is waiting, then disconnects. */
  @Override
  public void close() {
    scheduler.shutdownNow();
    try {
      connection.close();
    } catch (MqttConnectionException e) {
      log.debug("{} MQTT client did not close cleanly: {}", settings.provider(), e.getMessage());
    }
  }

  private void connect() {
    try {
      connection.connect();
    } catch (MqttConnectionException e) {
      log.warn("{} MQTT connection to {} failed: {}; retrying in {} s", settings.provider(),
          settings.brokerUri(), e.getMessage(), CONNECT_RETRY_SECONDS);
      if (!scheduler.isShutdown()) {
        scheduler.schedule(this::connect, CONNECT_RETRY_SECONDS, TimeUnit.SECONDS);
      }
    }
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

  private final class ConnectionListener implements MqttConnection.Listener {
    @Override
    public void connected(boolean reconnect, String serverUri) {
      log.info("{} MQTT {} {} to {} (clientId={})", settings.provider(),
          settings.mqttV5() ? "5" : "3.1.1", reconnect ? "reconnected" : "connected", serverUri,
          settings.clientId());
      closeCircuit();
    }

    @Override
    public void connectionLost(@Nullable String reason) {
      log.warn("{} MQTT connection lost: {}; reconnecting", settings.provider(),
          reason == null ? "unknown cause" : reason);
    }

    @Override
    public void published() {
      closeCircuit();
    }

    @Override
    public void failed() {
      dropped("error");
      recordFailure();
    }

    @Override
    public void refused(@Nullable String topic, String reason) {
      // The connection works and the broker may accept other topics, so keep publishing.
      closeCircuit();
      String topicRoot = topic == null ? "" : topic.split("/", 2)[0];
      if (loggedRefusals.add(topicRoot + " " + reason)) {
        log.error("{} MQTT broker refused a message to {}: {} (logged once for {}/...)",
            settings.provider(), topic, reason, topicRoot);
      }
      dropped("refused");
    }
  }
}
