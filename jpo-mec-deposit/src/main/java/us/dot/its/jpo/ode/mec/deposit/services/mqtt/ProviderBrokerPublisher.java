package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderMqttClient;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderPayloadEncoder;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderTopicBuilder;
import us.dot.its.jpo.ode.mec.deposit.utils.TimPacketId;

/**
 * Publishes to a provider whose topics and payload formats are data rather than code: every
 * provider except ETX.
 *
 * <p>A message that asks to be retained is retained only if the client uses MQTT 5 and the API
 * marks its type's publish topic {@code retain}. It is then given an expiry, so it can't stay on
 * the broker forever.
 */
@Slf4j
public class ProviderBrokerPublisher implements BrokerPublisher {
  private static final String METRIC_SKIPPED = "skipped";
  private static final String TAG_PROVIDER = "provider";
  private static final byte[] CLEAR = new byte[0];

  private final String provider;
  private final Map<String, MessageTopic> publishTopics;
  private final ProviderMqttClient client;
  private final MeterRegistry registry;
  private final Set<String> warned = ConcurrentHashMap.newKeySet();

  /**
   * Creates the publisher.
   *
   * @param publishTopics publish settings by message type
   */
  public ProviderBrokerPublisher(String provider, Map<String, MessageTopic> publishTopics,
      ProviderMqttClient client, MeterRegistry registry) {
    this.provider = provider;
    this.publishTopics = publishTopics;
    this.client = client;
    this.registry = registry;
    publishTopics.values().stream().filter(topic -> Boolean.TRUE.equals(topic.retain()))
        .forEach(topic -> {
          if (client.isMqttV5()) {
            log.info("{} {} messages are retained when they ask to be, on {}", provider,
                topic.messageType(), topic.topic());
          } else {
            log.warn("{} {} messages are not retained: retained messages need MQTT 5 for their "
                + "expiry", provider, topic.messageType());
          }
        });
  }

  @Override
  public String provider() {
    return provider;
  }

  public boolean isConnected() {
    return client.isConnected();
  }

  public int topicCount() {
    return publishTopics.size();
  }

  @Override
  public Optional<BrokerPublishPayload> prepare(DepositMessage message) {
    MessageTopic settings = publishTopics.get(message.type().name());
    Retention retention = message.retention();
    boolean retains =
        settings != null && Boolean.TRUE.equals(settings.retain()) && client.isMqttV5();
    if (retains && missingMapDeploymentTopic(message, settings)) {
      report(METRIC_SKIPPED, message.type(), "retained MAP requires a deployment-specific topic");
      return Optional.empty();
    }
    if (retention.mode() == Retention.Mode.CLEAR) {
      return retains ? clear(settings, message, retention.reason()) : Optional.empty();
    }
    if (settings == null) {
      report(METRIC_SKIPPED, message.type(), "no publish topic is configured for it");
      return Optional.empty();
    }
    Set<String> topics = topics(settings, message);
    if (topics.isEmpty()) {
      report(METRIC_SKIPPED, message.type(), "no topic could be built from " + settings.topic());
      return Optional.empty();
    }
    Optional<byte[]> payload = ProviderPayloadEncoder.encode(message.message(),
        settings.payloadFormat(), settings.payloadEncoding(), message.depositedAt(),
        message.latitude(), message.longitude());
    if (payload.isEmpty()) {
      report(METRIC_SKIPPED, message.type(), "payload format " + settings.payloadFormat() + "/"
          + settings.payloadEncoding() + " is not supported");
      return Optional.empty();
    }
    if (!ProviderPayloadEncoder.matchesFormat(message.message(), settings.payloadFormat())) {
      report("format.mismatch", message.type(),
          "messages don't match format " + settings.payloadFormat() + "; published anyway");
    }
    boolean retain = retains && retention.mode() == Retention.Mode.RETAIN;
    boolean clearAfter = retains && retention.mode() == Retention.Mode.CANCEL;
    Long expiry = client.isMqttV5() ? settings.messageExpirySeconds() : null;
    return Optional.of(new BrokerPublishPayload(topics, payload.get(), settings.qos(), retain,
        retain ? retention.expirySeconds(expiry) : expiry, clearAfter,
        clearAfter ? retention.reason() : null));
  }

  private static boolean missingMapDeploymentTopic(DepositMessage message, MessageTopic settings) {
    return message.type() == EtxMessageType.MAP
        && message.retention().mode() != Retention.Mode.NONE
        && (!settings.topic().endsWith("/mapDeploymentId")
            || message.targets().stream().anyMatch(target -> target.mapDeploymentId() <= 0));
  }

  @Override
  public Set<String> publish(BrokerPublishPayload payload) {
    Set<String> sent = BrokerPublisher.publishEach(payload.topics(),
        topic -> publishTopic(topic, payload));
    if (payload.retain() && payload.payload().length == 0) {
      clearedCounter(payload.reason()).increment(sent.size());
    } else if (payload.retain()) {
      Counter.builder("mec-deposit.provider.mqtt.retained").tag(TAG_PROVIDER, provider)
          .register(registry).increment(sent.size());
    }
    return sent;
  }

  private void publishTopic(String topic, BrokerPublishPayload payload) {
    try {
      client.publish(topic, payload.payload(), payload.qos(), payload.retain(),
          payload.expirySeconds());
    } finally {
      if (payload.clearAfter()) {
        clear(topic, payload.qos(), payload.reason());
      }
    }
  }

  /** The message's topics; a {@code packetId} level becomes a TIM's packet ID. */
  private static Set<String> topics(MessageTopic settings, DepositMessage message) {
    String packetId = message.type() == EtxMessageType.TIM
        ? TimPacketId.of(message.message()).orElse(null) : null;
    Set<String> topics = new LinkedHashSet<>();
    message.targets().forEach(target -> ProviderTopicBuilder.build(settings, target, packetId)
        .ifPresent(topics::add));
    return topics;
  }

  /** Topics whose retained message should be cleared, with an empty payload. */
  private Optional<BrokerPublishPayload> clear(MessageTopic settings, DepositMessage message,
      String reason) {
    Set<String> topics = topics(settings, message);
    // An empty retained message removes the topic's retained message.
    return topics.isEmpty() ? Optional.empty()
        : Optional.of(new BrokerPublishPayload(topics, CLEAR, settings.qos(), true, null, false,
            reason));
  }

  /** Publishes an empty retained message, which removes the topic's retained message. */
  private void clear(String topic, Integer qos, String reason) {
    try {
      client.publish(topic, CLEAR, qos, true, null);
      clearedCounter(reason).increment();
    } catch (MessageNotSentException e) {
      // The client counts failed attempts and queues retained clears for retry.
    }
  }

  private Counter clearedCounter(String reason) {
    return Counter.builder("mec-deposit.provider.mqtt.cleared").tag(TAG_PROVIDER, provider)
        .tag("reason", reason == null ? "requested" : reason).register(registry);
  }

  @Override
  public void close() {
    client.close();
  }

  /** Counts every occurrence, but warns only about the first of each kind. */
  private void report(String metric, EtxMessageType type, String reason) {
    Counter.builder("mec-deposit.provider.mqtt." + metric).tag(TAG_PROVIDER, provider)
        .tag("message.type", type.name()).register(registry).increment();
    if (warned.add(type + reason)) {
      log.warn("{} {} messages: {} (warned once)", provider, type, reason);
    }
  }
}
