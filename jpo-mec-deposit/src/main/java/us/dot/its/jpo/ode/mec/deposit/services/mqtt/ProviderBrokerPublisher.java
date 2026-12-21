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
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderMqttClient;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderPayloadEncoder;
import us.dot.its.jpo.ode.mec.deposit.provider.ProviderTopicBuilder;

/**
 * Publishes to a provider whose topics and payload formats are data rather than code: every
 * provider except ETX.
 */
@Slf4j
public class ProviderBrokerPublisher implements BrokerPublisher {
  private static final String METRIC_SKIPPED = "skipped";
  private static final String TAG_PROVIDER = "provider";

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
    if (settings == null) {
      report(METRIC_SKIPPED, message.type(), "no publish topic is configured for it");
      return Optional.empty();
    }
    Set<String> topics = new LinkedHashSet<>();
    message.targets().forEach(
        target -> ProviderTopicBuilder.build(settings, target).ifPresent(topics::add));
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
    return Optional.of(new BrokerPublishPayload(topics, payload.get(), settings.qos()));
  }

  @Override
  public Set<String> publish(BrokerPublishPayload payload, boolean retain) {
    return BrokerPublisher.publishEach(payload.topics(),
        topic -> client.publish(topic, payload.payload(), payload.qos(), retain));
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
