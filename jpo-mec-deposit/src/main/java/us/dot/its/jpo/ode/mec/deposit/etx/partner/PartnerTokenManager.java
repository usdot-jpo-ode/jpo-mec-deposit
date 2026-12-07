package us.dot.its.jpo.ode.mec.deposit.etx.partner;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.AuthToken;

/**
 * Manages authentication tokens for Partner API interactions. Handles token storage, validation,
 * and refresh.
 */
@Slf4j
@Component
public class PartnerTokenManager {
  private final PartnerClient partnerApiClient;
  private String currentToken;
  private long expirationTime;

  public PartnerTokenManager(PartnerClient etxApi) {
    this.partnerApiClient = etxApi;
  }

  /**
   * Gets a valid authentication token, refreshing if necessary.
   *
   * @return Valid authentication token
   */
  public synchronized String getValidToken() {
    if (currentToken == null || System.currentTimeMillis() >= expirationTime) {
      refreshToken();
    }
    return currentToken;
  }

  /**
   * Like {@link #getValidToken()}, but throws the sign-in error instead of logging it.
   *
   * @return Valid authentication token
   * @throws RestClientException if signing in fails
   */
  public synchronized String requireValidToken() {
    if (currentToken == null || System.currentTimeMillis() >= expirationTime) {
      AuthToken authToken = partnerApiClient.requestToken();
      if (authToken == null || authToken.getAccessToken() == null) {
        throw new RestClientException("The API returned no token");
      }
      store(authToken);
    }
    return currentToken;
  }

  private void refreshToken() {
    store(partnerApiClient.getToken());
  }

  private void store(AuthToken authToken) {
    if (authToken != null) {
      currentToken = authToken.getAccessToken();
      // Set expiration 10 seconds before actual expiry to allow for processing time
      expirationTime = System.currentTimeMillis() + (authToken.getExpiresIn() * 1000L) - 10000L;
      log.info("Partner token refreshed, valid for {} seconds", authToken.getExpiresIn());
    } else {
      log.error("Failed to refresh partner token");
    }
  }
}
