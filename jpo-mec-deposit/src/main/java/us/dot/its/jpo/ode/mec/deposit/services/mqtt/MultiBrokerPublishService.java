package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;

/**
 * Publishes messages to every active provider. A provider that fails doesn't affect the others.
 */
@Slf4j
public class MultiBrokerPublishService implements AutoCloseable {
  @Getter
  private final List<BrokerPublisher> publishers;
  private final MeterRegistry meterRegistry;

  /**
   * Creates a fanout service.
   *
   * @param publishers the active providers' publishers
   * @param meterRegistry metrics registry
   */
  public MultiBrokerPublishService(List<BrokerPublisher> publishers, MeterRegistry meterRegistry) {
    this.publishers = List.copyOf(publishers);
    this.meterRegistry = meterRegistry;
  }

  /**
   * Publishes a message to each active provider that wants it.
   *
   * @param wanted accepts the keys of the providers to publish to
   * @throws MqttFanoutException if publishing fails and there is only one active provider
   */
  public MqttFanoutPublishResult publish(DepositMessage message, Predicate<String> wanted,
      boolean retain) {
    Set<String> successful = new LinkedHashSet<>();
    Set<String> published = new LinkedHashSet<>();
    Set<String> attempted = new LinkedHashSet<>();
    for (BrokerPublisher publisher : publishers) {
      String provider = publisher.provider();
      if (!wanted.test(provider)) {
        continue;
      }
      try {
        Optional<BrokerPublishPayload> payload = publisher.prepare(message);
        if (payload.isEmpty() || payload.get().topics().isEmpty()) {
          continue;
        }
        attempted.addAll(payload.get().topics());
        publisher.publish(payload.get(), retain);
        counter("success", provider).increment();
        successful.add(provider.toUpperCase(Locale.ROOT));
        published.addAll(payload.get().topics());
      } catch (Exception e) {
        counter("failure", provider).increment();
        log.error("MQTT publish failed for provider {}: {}", provider, e.getMessage(), e);
        if (publishers.size() == 1) {
          throw new MqttFanoutException(attempted, e);
        }
      }
    }
    return new MqttFanoutPublishResult(successful, published.isEmpty() ? attempted : published);
  }

  /** Whether any active provider is accepted by {@code wanted}. */
  public boolean anyProvider(Predicate<String> wanted) {
    return publishers.stream().map(BrokerPublisher::provider).anyMatch(wanted);
  }

  @Override
  public void close() {
    publishers.forEach(BrokerPublisher::close);
  }

  private Counter counter(String outcome, String provider) {
    return Counter.builder("mec-deposit.mqtt.publish").tag("broker", provider)
        .tag("outcome", outcome).register(meterRegistry);
  }
}
