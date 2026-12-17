package us.dot.its.jpo.ode.mec.deposit.models.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * One entry of {@code GET /prd/v3/providers}. Enumerated values are kept as strings so values added
 * to the API later don't break this service.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ProviderResponse(String key, Boolean enabled, Mqtt mqtt, String credentialsPath) {

  /**
   * Connection settings. Host, protocol, port and TLS are only set for STATIC providers.
   * Generic providers use NONE or USERNAME_PASSWORD authentication. ETX_CONNECTION
   * obtains credentials through registration. Protocols are tcp, ssl, ws and wss.
   * {@code version} is {@code V3_1_1} or {@code V5}, or null if the API doesn't serve it.
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Mqtt(String connectionSource, String host, String protocol, Integer port,
      Boolean tls, String authType, String version) {

    /** Settings without an MQTT version, as from an API that doesn't serve one. */
    public Mqtt(String connectionSource, String host, String protocol, Integer port, Boolean tls,
        String authType) {
      this(connectionSource, host, protocol, port, tls, authType, null);
    }
  }
}
