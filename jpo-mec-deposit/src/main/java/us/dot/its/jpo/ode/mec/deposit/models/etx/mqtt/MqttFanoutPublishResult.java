package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Outcome of publishing a message to every provider that wants it.
 *
 * @param mqttBrokerTargets uppercase names of the providers the message was sent to (e.g. ETX)
 * @param topics topics sent to, or the topics attempted if the message was not sent to any
 * @param failures why the message was not sent, by uppercase provider name
 */
public record MqttFanoutPublishResult(Set<String> mqttBrokerTargets, Set<String> topics,
    Map<String, String> failures) {

  /** Copies the collections. */
  public MqttFanoutPublishResult {
    mqttBrokerTargets = Collections.unmodifiableSet(new LinkedHashSet<>(mqttBrokerTargets));
    topics = Collections.unmodifiableSet(new LinkedHashSet<>(topics));
    failures = Collections.unmodifiableMap(new LinkedHashMap<>(failures));
  }
}
