package us.dot.its.jpo.ode.mec.deposit.config;

import java.net.http.HttpClient;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.web.client.RestTemplate;

/**
 * Configuration class for setting up the RestTemplate bean. This class provides a configured
 * RestTemplate instance for making HTTP requests with JSON message conversion capabilities.
 */
@Configuration
public class RestTemplateConfig {

  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(10);
  // The API polls a pending ETX registration for up to 75 seconds before answering.
  private static final Duration REGISTRATION_READ_TIMEOUT = Duration.ofSeconds(120);

  /**
   * Creates and configures a RestTemplate bean with JSON message conversion support and
   * timeouts, so an unresponsive API can't block the caller forever.
   *
   * @return A configured RestTemplate instance with MappingJackson2HttpMessageConverter
   */
  @Bean
  public RestTemplate restTemplate() {
    // Not HttpURLConnection, Spring's default: it reports a 401 to a POST as a connection error.
    HttpClient httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(CONNECT_TIMEOUT).build();
    JdkClientHttpRequestFactory standard = new JdkClientHttpRequestFactory(httpClient);
    standard.setReadTimeout(READ_TIMEOUT);
    JdkClientHttpRequestFactory registration = new JdkClientHttpRequestFactory(httpClient);
    registration.setReadTimeout(REGISTRATION_READ_TIMEOUT);

    RestTemplate template = new RestTemplate(
        (uri, method) -> (uri.getPath().endsWith("/registration") ? registration : standard)
            .createRequest(uri, method));
    template.getMessageConverters().add(new MappingJackson2HttpMessageConverter());
    return template;
  }
}
