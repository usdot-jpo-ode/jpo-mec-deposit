package us.dot.its.jpo.ode.mec.deposit.models.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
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
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record MessageTopic(String messageType, String topic, String payloadFormat,
      String payloadEncoding, Geohash geohash) {
  }
}
