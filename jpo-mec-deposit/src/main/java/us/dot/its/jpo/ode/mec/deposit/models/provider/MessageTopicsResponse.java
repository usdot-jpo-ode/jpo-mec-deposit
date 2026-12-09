package us.dot.its.jpo.ode.mec.deposit.models.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
import org.springframework.lang.Nullable;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse.Geohash;

/**
 * Response of {@code GET /prd/v3/providers/{key}/message-topics}. Only the publish topics are read.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MessageTopicsResponse(List<MessageTopic> publish) {

  /**
   * Where and how to publish one message type.
   *
   * @param geohash how to expand the geohash symbol; not in the response, filled in from the ACL
   *        rule that allows the topic
   * @param qos QoS to publish with; null to use {@code MQTT_QOS}
   * @param retain whether messages that ask to be retained may be; null means no
   * @param messageExpirySeconds longest time a retained message is kept; null for the default
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record MessageTopic(String messageType, String topic, String payloadFormat,
      String payloadEncoding, Geohash geohash, @Nullable Integer qos, @Nullable Boolean retain,
      @Nullable Long messageExpirySeconds) {

    /** Settings without QoS or retain, as from an API that doesn't serve them. */
    public MessageTopic(String messageType, String topic, String payloadFormat,
        String payloadEncoding, Geohash geohash) {
      this(messageType, topic, payloadFormat, payloadEncoding, geohash, null, null, null);
    }

    /** The same settings with other geohash settings. */
    public MessageTopic withGeohash(Geohash geohash) {
      return new MessageTopic(messageType, topic, payloadFormat, payloadEncoding, geohash, qos,
          retain, messageExpirySeconds);
    }
  }
}
