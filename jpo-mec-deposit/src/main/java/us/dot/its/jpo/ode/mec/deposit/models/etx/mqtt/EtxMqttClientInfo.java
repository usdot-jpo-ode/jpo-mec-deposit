package us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Represents information about an MQTT client for ETX (Edge Traffic Exchange).
 */
@AllArgsConstructor
@NoArgsConstructor
@Data
@Builder
public class EtxMqttClientInfo {
  /**
   * Verizon ClientInfoMessage session ID. The broker publishes this once per MQTT subscription as a
   * JSON int64 named {@code sessionID}.
   */
  @JsonProperty("sessionID")
  private Long sessionId;
}
