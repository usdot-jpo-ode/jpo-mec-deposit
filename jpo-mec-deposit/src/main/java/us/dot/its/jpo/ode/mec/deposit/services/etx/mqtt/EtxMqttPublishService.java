package us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.integration.mqtt.core.ClientManager;
import org.springframework.integration.mqtt.support.MqttHeaders;
import org.springframework.lang.Nullable;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.stereotype.Service;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxUtil;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.EtxMqttClientInfo;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.RegistrationConfiguration;

/**
 * Service for handling MQTT message publishing with rate limiting and retry capabilities.
 */
@Slf4j
@Service
@ConditionalOnProperty(value = {"mec-deposit.etx.enabled"}, havingValue = "true")
public class EtxMqttPublishService {
  private static final long SESSION_WAIT_LOG_INTERVAL_MS = 5_000L;

  /**
   * Result of one ASN.1 publish attempt.
   */
  public enum Asn1PublishStatus {
    SENT,
    SKIPPED_RATE_LIMIT,
    SKIPPED_NO_SESSION
  }

  private final MessageChannel mqttOutboundChannel;
  private final PartnerApiProperties partnerApiProperties;
  @Nullable
  private final ClientManager<IMqttAsyncClient, MqttConnectOptions> clientManager;
  private final AtomicInteger messageCount = new AtomicInteger(0);
  private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
  private final int maxMessagesPerSecond;
  private final Counter rateLimitSkippedCounter;
  private final AtomicInteger currentRate = new AtomicInteger(0);
  private final AtomicInteger availableTokens;
  private final boolean requireSessionId;
  private volatile boolean sessionIdAvailable = false;
  private final AtomicLong lastSessionWaitLogAtMs = new AtomicLong(0L);

  /**
   * Constructs an EtxMqttService with the specified parameters.
   *
   * @param mqttOutboundChannel The channel for outbound MQTT messages
   * @param partnerApiProperties Properties for accessing ETX configuration
   * @param mqttProperties MQTT configuration properties
   * @param registry Metrics registry for monitoring
   */
  public EtxMqttPublishService(MessageChannel mqttOutboundChannel,
      PartnerApiProperties partnerApiProperties, EtxMqttProperties mqttProperties,
      MeterRegistry registry) {
    this(mqttOutboundChannel, partnerApiProperties, mqttProperties, registry, null);
  }

  /**
   * Constructs an EtxMqttService with the shared Paho client used to reject publishes while
   * disconnected.
   *
   * @param mqttOutboundChannel The channel for outbound MQTT messages
   * @param partnerApiProperties Properties for accessing ETX configuration
   * @param mqttProperties MQTT configuration properties
   * @param registry Metrics registry for monitoring
   * @param clientManager ETX MQTT client, absent in tests that only exercise the channel
   */
  @Autowired
  public EtxMqttPublishService(MessageChannel mqttOutboundChannel,
      PartnerApiProperties partnerApiProperties, EtxMqttProperties mqttProperties,
      MeterRegistry registry,
      @Nullable ClientManager<IMqttAsyncClient, MqttConnectOptions> clientManager) {
    this.mqttOutboundChannel = mqttOutboundChannel;
    this.partnerApiProperties = partnerApiProperties;
    this.clientManager = clientManager;
    this.maxMessagesPerSecond = mqttProperties.getMaxMessagesPerSecond();
    this.requireSessionId = mqttProperties.isRequireSessionId();

    this.rateLimitSkippedCounter = Counter.builder("mec-deposit.etx.mqtt.ratelimit.skipped")
        .description("Number of messages skipped due to rate limiting").register(registry);

    // Add gauge metric for current publish rate
    registry.gauge("mec-deposit.etx.mqtt.publish.rate", currentRate);

    this.availableTokens = new AtomicInteger(maxMessagesPerSecond);

    // Modify the scheduler to refill tokens instead of just counting
    scheduler.scheduleAtFixedRate(() -> {
      availableTokens.set(maxMessagesPerSecond);
      int count = messageCount.getAndSet(0);
      currentRate.set(count);
      if (count > 0) {
        log.info("Published {} messages in the last second", count);
      } else {
        log.debug("No messages published in the last second");
      }
    }, 1, 1, TimeUnit.SECONDS);
  }

  /**
   * Checks the config file once at startup to pre-populate the in-memory session ID cache so the
   * hot publish path does not read disk when a session ID was already persisted from a prior run.
   */
  @PostConstruct
  public void init() {
    if (requireSessionId) {
      sessionIdAvailable = readSessionIdFromDisk();
      if (sessionIdAvailable) {
        log.info("Verizon ETX session ID found on disk at startup — caching in memory");
      } else {
        log.info("No Verizon ETX session ID on disk at startup — will cache when received");
      }
    }
  }

  /**
   * Called by the MQTT subscription service when a ClientInfo message arrives with a new session
   * ID. Updates the in-memory cache so subsequent publishes skip the disk check.
   *
   * @param clientInfo The client info received from the vzimp/1/ClientInfo topic
   */
  public void notifySessionId(EtxMqttClientInfo clientInfo) {
    if (clientInfo != null && clientInfo.getSessionId() != null) {
      sessionIdAvailable = true;
      log.info("Verizon ETX session ID received and cached in memory");
    }
  }

  /**
   * Publishes ASN.1 encoded bytes to the specified MQTT topic.
   *
   * @param topic The MQTT topic to publish to
   * @param asn1Bytes The ASN.1 encoded message bytes
   * @param retain Whether to retain the message on the broker
   * @return whether the bytes were sent, skipped for rate limit, or skipped for a missing session
   */
  public Asn1PublishStatus publishAsn1Bytes(String topic, byte[] asn1Bytes, boolean retain) {
    if (requireSessionId && !sessionIdAvailable) {
      logSessionWait(topic);
      return Asn1PublishStatus.SKIPPED_NO_SESSION;
    }

    if (!isClientConnected()) {
      throw new IllegalStateException("ETX MQTT client is not connected (32104)");
    }

    // Rate limiting logic - this must be thread safe (before it wasn't)
    if (availableTokens.decrementAndGet() < 0) {
      availableTokens.incrementAndGet();
      rateLimitSkippedCounter.increment();
      log.debug("Skipping message publish - exceeded rate limit of {} Hz", maxMessagesPerSecond);
      return Asn1PublishStatus.SKIPPED_RATE_LIMIT;
    }


    try {
      Message<byte[]> message =
          MessageBuilder.withPayload(asn1Bytes).setHeader(MqttHeaders.TOPIC, topic)
              .setHeader(MqttHeaders.RETAINED, retain).setHeader(MqttHeaders.QOS, 0).build();

      log.debug("Attempting to publish message to topic: {} (size: {} bytes)", topic,
          asn1Bytes.length);
      boolean sent = mqttOutboundChannel.send(message, 500);
      if (!sent) {
        throw new RuntimeException("Failed to send message to MQTT channel");
      }

      messageCount.incrementAndGet();
      log.debug("Successfully published message to topic: {}", topic);
      return Asn1PublishStatus.SENT;
    } catch (Exception e) {
      log.error("Error publishing message to topic {}: {}", topic, e.getMessage());
      log.error("Message size: {} bytes, Topic: {}", asn1Bytes.length, topic);
      throw e;
    }
  }

  /**
   * Reads config.json from disk to check for an existing session ID. Only called once at startup
   * and should not be used in the hot publish path.
   *
   * @return true if a session ID is present on disk
   */
  private boolean readSessionIdFromDisk() {
    try {
      String configPath = partnerApiProperties.getCertificatePath() + "/config.json";
      RegistrationConfiguration config = EtxUtil.readConfigFile(configPath);
      return config != null && config.getEtxSessionID() != null
          && config.getEtxSessionID().getSessionId() != null;
    } catch (Exception e) {
      log.debug("Error reading session ID from disk: {}", e.getMessage());
      return false;
    }
  }

  /**
   * A missing client manager means this service was built without the broker (unit tests). A live
   * manager that has not connected yet must fail the publish so the health monitor counts it.
   *
   * @return true when a publish may be handed to the outbound channel
   */
  private boolean isClientConnected() {
    if (clientManager == null) {
      return true;
    }
    IMqttAsyncClient client = clientManager.getClient();
    return client != null && client.isConnected();
  }

  /**
   * Logs the missing-session wait at most once per interval. ClientInfo is one message per MQTT
   * session, so per-topic warnings would otherwise flood the Kafka listener threads.
   */
  private void logSessionWait(String topic) {
    long now = System.currentTimeMillis();
    long previous = lastSessionWaitLogAtMs.get();
    if (now - previous < SESSION_WAIT_LOG_INTERVAL_MS) {
      return;
    }
    if (lastSessionWaitLogAtMs.compareAndSet(previous, now)) {
      log.warn(
          "No Verizon ETX session ID available, skipping message publish to topic: {}. "
              + "Waiting for Verizon ETX session ID from vzimp/1/ClientInfo topic...",
          topic);
    }
  }

}
