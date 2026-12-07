package us.dot.its.jpo.ode.mec.deposit.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * One entry of {@code GET /prd/v3/providers}. Enumerated values are kept as strings so values added
 * to the API later don't break this service.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ProviderResponse(String key, Boolean enabled, Mqtt mqtt, String credentialsPath,
    String payloadFormat) {

  /** Connection settings. Host, protocol, port and TLS are only set for STATIC providers. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Mqtt(String connectionSource, String host, String protocol, Integer port,
      Boolean tls, String authType) {
  }
}
