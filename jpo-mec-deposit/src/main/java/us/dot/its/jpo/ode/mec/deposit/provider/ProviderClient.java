package us.dot.its.jpo.ode.mec.deposit.provider;

import java.util.List;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerTokenManager;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse;
import us.dot.its.jpo.ode.mec.deposit.models.provider.ProviderCredentialsResponse;
import us.dot.its.jpo.ode.mec.deposit.models.provider.ProviderResponse;

/**
 * Reads MQTT provider settings from the v3 API. Failures are thrown as
 * {@link RestClientException}s for the caller to handle.
 */
@Component
public class ProviderClient {
  private final PartnerApiProperties apiProperties;
  private final PartnerTokenManager tokenManager;
  private final RestTemplate restTemplate;

  /**
   * Creates the client.
   */
  public ProviderClient(PartnerApiProperties apiProperties, PartnerTokenManager tokenManager,
      RestTemplate restTemplate) {
    this.apiProperties = apiProperties;
    this.tokenManager = tokenManager;
    this.restTemplate = restTemplate;
  }

  /** Lists the enabled providers. */
  public List<ProviderResponse> listProviders() {
    return List.of(get(ProviderResponse[].class));
  }

  /** Gets a provider's message topics. */
  public MessageTopicsResponse getMessageTopics(String key) {
    return get(MessageTopicsResponse.class, key, "message-topics");
  }

  /** Gets a provider's ACL rules that apply to this service's account. */
  public List<AclRuleResponse> getAclRules(String key) {
    return List.of(get(AclRuleResponse[].class, key, "acl-rules"));
  }

  /** Gets a provider's MQTT credentials. */
  public ProviderCredentialsResponse getCredentials(String key) {
    return get(ProviderCredentialsResponse.class, key, "credentials");
  }

  private <T> T get(Class<T> type, String... segments) {
    HttpHeaders headers = new HttpHeaders();
    headers.setBearerAuth(tokenManager.requireValidToken());
    headers.setAccept(List.of(MediaType.APPLICATION_JSON));
    String uri = UriComponentsBuilder.fromUriString(apiProperties.getBaseUri())
        .pathSegment("prd", "v3", "providers").pathSegment(segments).toUriString();
    T body = restTemplate.exchange(uri, HttpMethod.GET, new HttpEntity<>(headers), type).getBody();
    if (body == null) {
      throw new RestClientException("Empty response from " + uri);
    }
    return body;
  }
}
