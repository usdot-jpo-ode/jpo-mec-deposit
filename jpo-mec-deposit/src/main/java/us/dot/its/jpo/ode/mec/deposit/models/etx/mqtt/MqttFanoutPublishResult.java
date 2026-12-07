package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Outcome of publishing a message to every provider that wants it.
 *
 * @param mqttBrokerTargets uppercase names of the providers that accepted the message (e.g. ETX)
 * @param topics topics published to, or the topics attempted if no provider accepted the message
 */
public record MqttFanoutPublishResult(Set<String> mqttBrokerTargets, Set<String> topics) {

  /** Copies the sets. */
  public MqttFanoutPublishResult {
    mqttBrokerTargets = Collections.unmodifiableSet(new LinkedHashSet<>(mqttBrokerTargets));
    topics = Collections.unmodifiableSet(new LinkedHashSet<>(topics));
  }
}
