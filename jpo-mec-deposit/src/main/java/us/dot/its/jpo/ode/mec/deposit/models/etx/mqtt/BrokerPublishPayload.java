package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import java.util.Set;

/**
 * What to publish to one provider: the same payload on each topic.
 */
public record BrokerPublishPayload(Set<String> topics, byte[] payload) {
}
