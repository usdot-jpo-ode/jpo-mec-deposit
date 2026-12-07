package us.dot.its.jpo.ode.mec.deposit.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

/**
 * Response of {@code GET /prd/v3/providers/{key}/message-topics}. Only the publish topics are read.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MessageTopicsResponse(List<MessageTopic> publish) {

  /** Where and how to publish one message type. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record MessageTopic(String messageType, String topic, String payloadFormat,
      String payloadEncoding, Geohash geohash) {
  }

  /** How to expand the geohash symbol in a topic. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Geohash(String symbol, Integer publishPrecision) {
  }
}
