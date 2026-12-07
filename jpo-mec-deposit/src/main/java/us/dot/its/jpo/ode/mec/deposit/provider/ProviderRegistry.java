package us.dot.its.jpo.ode.mec.deposit.provider;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientException;
import us.dot.its.jpo.ode.mec.deposit.models.mb.mqtt.MbMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageTopicsResponse.MessageTopic;

/**
 * The providers this deployment publishes to. Loaded from the API once, while the application
 * context is created and so before the Kafka listeners start; read-only after that. Changes made in
 * the API take effect on restart.
 */
@Slf4j
@Component
@DependsOn("removedSettingsCheck")
public class ProviderRegistry {
  /** Waits between attempts: five retries over about a minute. */
  static final List<Duration> RETRY_DELAYS = List.of(Duration.ofSeconds(2), Duration.ofSeconds(5),
      Duration.ofSeconds(10), Duration.ofSeconds(18), Duration.ofSeconds(25));

  private final MqttProvidersProperties properties;
  private final ProviderClient client;
  private final MbMqttProperties mbProperties;
  private Map<String, LoadedProvider> providers = Map.of();

  /**
   * Creates the registry.
   *
   * @param mbProperties the locally configured MB broker; if enabled, the service still has
   *        somewhere to publish when no API provider can be used
   */
  public ProviderRegistry(MqttProvidersProperties properties, ProviderClient client,
      MbMqttProperties mbProperties) {
    this.properties = properties;
    this.client = client;
    this.mbProperties = mbProperties;
  }

  /**
   * Loads the configured providers.
   *
   * @throws IllegalStateException if the API can't be used or no configured provider is usable
   */
  @PostConstruct
  public void load() {
    Set<String> keys = properties.getProviders().stream().filter(StringUtils::hasText)
        .map(key -> key.trim().toLowerCase(Locale.ROOT))
        .collect(Collectors.toCollection(LinkedHashSet::new));
    if (keys.isEmpty()) {
      log.warn("MQTT_PROVIDERS is empty; no API provider will be published to");
      return;
    }

    Map<String, ProviderResponse> available = listProviders();
    Map<String, LoadedProvider> loaded = new LinkedHashMap<>();
    for (String key : keys) {
      try {
        LoadedProvider provider = loadProvider(key, available.get(key));
        loaded.put(key, provider);
        log.info("Loaded MQTT provider {}", provider);
      } catch (IllegalStateException | RestClientException e) {
        log.error("MQTT provider '{}' will not be published to: {}", key, describe(e));
      }
    }
    if (loaded.isEmpty() && !mbProperties.isEnabled()) {
      throw new IllegalStateException(
          "None of the providers in MQTT_PROVIDERS can be used: " + keys);
    }
    providers = Collections.unmodifiableMap(loaded);
  }

  /** The usable providers, in configured order. */
  public Collection<LoadedProvider> getProviders() {
    return providers.values();
  }

  /** Whether the provider is configured and usable. */
  public boolean contains(String key) {
    return providers.containsKey(key);
  }

  private Map<String, ProviderResponse> listProviders() {
    try {
      Map<String, ProviderResponse> byKey = new HashMap<>();
      withRetry("provider list", client::listProviders)
          .forEach(provider -> byKey.put(provider.key(), provider));
      return byKey;
    } catch (HttpClientErrorException.Unauthorized | HttpClientErrorException.Forbidden e) {
      throw new IllegalStateException("The provider API rejected this service's account ("
          + e.getStatusCode() + "); check ETX_PARTNER_API_USERNAME and ETX_PARTNER_API_PASSWORD",
          e);
    } catch (RestClientException e) {
      throw new IllegalStateException("Could not load providers from the API: " + describe(e), e);
    }
  }

  private LoadedProvider loadProvider(String key, ProviderResponse response) {
    if (response == null || Boolean.FALSE.equals(response.enabled())) {
      throw new IllegalStateException("it is missing or disabled in the API");
    }
    ProviderResponse.Mqtt mqtt = response.mqtt();
    if (mqtt == null) {
      throw new IllegalStateException("the API returned no MQTT settings for it");
    }
    boolean etxConnection = "ETX_CONNECTION".equals(mqtt.connectionSource());
    if (LoadedProvider.ETX.equals(key) != etxConnection) {
      throw new IllegalStateException(
          "connection source " + mqtt.connectionSource() + " is not supported for it");
    }
    if (etxConnection) {
      return new LoadedProvider(key, null, null, null, Map.of());
    }

    String username = null;
    String password = null;
    String authType = Objects.requireNonNullElse(mqtt.authType(), "NONE");
    if ("USERNAME_PASSWORD".equals(authType)) {
      if (response.credentialsPath() == null) {
        throw new IllegalStateException("no MQTT credentials are stored for this account's role");
      }
      ProviderCredentialsResponse.Mqtt credentials =
          withRetry(key + " credentials", () -> client.getCredentials(key)).mqtt();
      if (credentials == null || !StringUtils.hasText(credentials.username())) {
        throw new IllegalStateException("the API returned no MQTT username");
      }
      username = credentials.username();
      password = credentials.password();
    } else if (!"NONE".equals(authType)) {
      throw new IllegalStateException("MQTT sign-in type " + authType + " is not supported");
    }

    MessageTopicsResponse topics =
        withRetry(key + " message topics", () -> client.getMessageTopics(key));
    Map<String, MessageTopic> publishTopics = new LinkedHashMap<>();
    if (topics.publish() != null) {
      topics.publish().forEach(topic -> publishTopics.put(topic.messageType(), topic));
    }
    addLocalTopics(key, response.payloadFormat(), topics.subscribe(), publishTopics);
    if (publishTopics.isEmpty()) {
      throw new IllegalStateException("neither the API nor this service has publish topics for it");
    }
    return new LoadedProvider(key, brokerUri(mqtt), username, password,
        Collections.unmodifiableMap(publishTopics));
  }

  /**
   * Adds the locally configured topics for message types the API lists no publish topic for. They
   * use the format and encoding the provider's subscribers expect, if the API lists those.
   */
  private void addLocalTopics(String key, String providerFormat, List<MessageTopic> subscribe,
      Map<String, MessageTopic> publishTopics) {
    Map<String, MessageTopic> subscribeTopics = new HashMap<>();
    if (subscribe != null) {
      subscribe.forEach(topic -> subscribeTopics.put(topic.messageType(), topic));
    }
    properties.getTopics().getOrDefault(key, Map.of()).forEach((name, topic) -> {
      String type = name.toUpperCase(Locale.ROOT);
      if (!StringUtils.hasText(topic) || publishTopics.containsKey(type)) {
        return;
      }
      MessageTopic subscribed = subscribeTopics.get(type);
      publishTopics.put(type, new MessageTopic(type, topic.trim(),
          subscribed == null ? providerFormat : subscribed.payloadFormat(),
          subscribed == null ? "BINARY" : subscribed.payloadEncoding()));
      log.info("Provider '{}' has no {} publish topic in the API; using {}", key, type, topic);
    });
  }

  static String brokerUri(ProviderResponse.Mqtt mqtt) {
    if (!StringUtils.hasText(mqtt.host()) || mqtt.port() == null) {
      throw new IllegalStateException("the API returned no host or port for it");
    }
    String protocol = mqtt.protocol() == null ? "tcp" : mqtt.protocol();
    if (Boolean.TRUE.equals(mqtt.tls())) {
      protocol = switch (protocol) {
        case "tcp" -> "ssl";
        case "ws" -> "wss";
        default -> protocol;
      };
    }
    if (!Set.of("tcp", "ssl", "ws", "wss").contains(protocol)) {
      throw new IllegalStateException("protocol " + protocol + " is not supported");
    }
    return protocol + "://" + mqtt.host() + ":" + mqtt.port();
  }

  /** Retries when the API is unreachable, times out or fails; any other error is thrown at once. */
  private <T> T withRetry(String what, Supplier<T> call) {
    for (Duration delay : RETRY_DELAYS) {
      try {
        return call.get();
      } catch (ResourceAccessException | HttpServerErrorException e) {
        log.warn("Could not load {} from the API ({}); retrying in {} s", what, describe(e),
            delay.toSeconds());
        pause(delay);
      }
    }
    return call.get();
  }

  /** Waits between attempts; overridden in tests. */
  void pause(Duration delay) {
    try {
      Thread.sleep(delay.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while loading providers", e);
    }
  }

  /** Response bodies may hold credentials, so messages that quote them are left out. */
  private static String describe(RuntimeException e) {
    if (e instanceof HttpStatusCodeException httpError) {
      return "HTTP " + httpError.getStatusCode();
    }
    if (e instanceof ResourceAccessException || e instanceof IllegalStateException) {
      return e.getMessage();
    }
    return e.getClass().getSimpleName();
  }
}
