package us.dot.its.jpo.ode.mec.deposit.models.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Response of {@code GET /prd/v3/providers/{key}/credentials}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ProviderCredentialsResponse(Mqtt mqtt) {

  /** MQTT username and password; never printed. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Mqtt(String username, String password) {
    @Override
    public String toString() {
      return "Mqtt[redacted]";
    }
  }
}
