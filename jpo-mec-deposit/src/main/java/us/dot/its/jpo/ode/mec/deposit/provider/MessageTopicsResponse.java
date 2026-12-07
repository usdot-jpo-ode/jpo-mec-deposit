package us.dot.its.jpo.ode.mec.deposit.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

/**
 * Response of {@code GET /prd/v3/providers/{key}/message-topics}. Entries in
 * {@code subscribe} are only used for their payload format and encoding.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MessageTopicsResponse(List<MessageTopic> publish, List<MessageTopic> subscribe) {

  /** Where and how to publish one message type. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record MessageTopic(String messageType, String topic, String payloadFormat,
      String payloadEncoding) {
  }
}
