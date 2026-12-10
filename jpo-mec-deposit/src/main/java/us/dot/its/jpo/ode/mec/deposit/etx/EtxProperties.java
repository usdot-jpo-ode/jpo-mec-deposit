package us.dot.its.jpo.ode.mec.deposit.etx;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import us.dot.its.jpo.asn.j2735.r2024.SPAT.SPAT;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxClientSubType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxClientType;

/**
 * Configuration properties for ETX integration. Defines partner API registration, MQTT broker
 * profiles (including TIM/MAP API depositors under the ETX broker), and client configuration.
 */
@Configuration
@ConfigurationProperties(prefix = "mec-deposit.etx")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EtxProperties {
  private static final String DEFAULT_PROFILE = "default";

  private EtxClientType clientType;
  private EtxClientSubType clientSubType;
  private PartnerApiProperties partnerApi;
  /**
   * Depositor settings by provider key. Providers without an entry use {@code default}.
   */
  @Builder.Default
  private Map<String, MqttBrokerProfile> mqttBrokers = new HashMap<>();

  /** Settings for one MQTT provider. */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class MqttBrokerProfile {
    private MqttBrokerDepositors depositors;
  }

  /**
   * MQTT depositor configuration for one broker (Kafka listeners use the ETX profile's MQTT
   * {@code kafka-topic} settings; keep values in sync when consuming the same topic for both
   * brokers).
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class MqttBrokerDepositors {
    private int staleMessageThreshold;
    private DepositorProperties bsm;
    private DepositorProperties psm;
    private DepositorProperties spat;
    private DepositorProperties tim;
    private DepositorProperties map;
    private DepositorProperties sdsm;
    private DepositorProperties geohash;
  }

  /**
   * Properties for ETX depositor configuration groups.
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class DepositorProperties {
    private MqttDepositorProperties mqtt;
    private ApiDepositorProperties api;
  }

  /**
   * Properties for the ETX Mqtt configuration.
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class MqttDepositorProperties {
    private Boolean enabled;
    private String kafkaTopic;
    private Boolean geofencePreviewEnabled;
    private SpatIntersectionFilterProperties intersectionFilter;
  }

  /**
   * Properties for the SPAT intersection filter configuration.
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class SpatIntersectionFilterProperties {
    private Boolean enabled;
    private List<Long> allowedIntersectionIds;
    private List<Long> blockedIntersectionIds;
  }

  /**
   * Properties for the ETX Api configuration.
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class ApiDepositorProperties {
    private Boolean enabled;
    private String kafkaTopic;
  }

  /**
   * Stale-message threshold in ms: the largest of the providers' settings, or 250 if none is set.
   */
  public int resolveStaleMessageThresholdMs() {
    int max = mqttBrokers.values().stream().map(MqttBrokerProfile::getDepositors)
        .filter(Objects::nonNull).mapToInt(MqttBrokerDepositors::getStaleMessageThreshold).max()
        .orElse(0);
    return max > 0 ? max : 250;
  }

  /**
   * Whether the given MQTT depositor kind is enabled for the provider (TIM/MAP refer to MQTT path
   * only).
   */
  public boolean isMqttDepositorEnabled(String provider, String depositorKind) {
    MqttBrokerDepositors deps = brokerDepositors(provider).orElse(null);
    DepositorProperties p = depositorPropertiesForKind(deps, depositorKind);
    return p != null && p.getMqtt() != null && Boolean.TRUE.equals(p.getMqtt().getEnabled());
  }

  /**
   * When true, TIM MQTT depositors resolve publish topics from Partner API geofence preview
   * geohashes instead of TIM data-frame region anchors.
   */
  public boolean isTimMqttGeofencePreviewEnabled() {
    return brokerDepositors("etx")
        .map(MqttBrokerDepositors::getTim)
        .map(DepositorProperties::getMqtt)
        .map(MqttDepositorProperties::getGeofencePreviewEnabled)
        .map(Boolean.TRUE::equals)
        .orElse(false);
  }

  /**
   * SPAT intersection filter evaluation for a specific broker profile.
   */
  public boolean passesSpatIntersectionFilter(String provider, SPAT spatMsg) {
    MqttBrokerDepositors deps = brokerDepositors(provider).orElse(null);
    if (deps == null || deps.getSpat() == null || deps.getSpat().getMqtt() == null) {
      return false;
    }
    if (!Boolean.TRUE.equals(deps.getSpat().getMqtt().getEnabled())) {
      return false;
    }
    SpatIntersectionFilterProperties filter = deps.getSpat().getMqtt().getIntersectionFilter();
    if (filter == null || !Boolean.TRUE.equals(filter.getEnabled())) {
      return true;
    }
    List<Long> allowedIntersectionIds = filter.getAllowedIntersectionIds();
    List<Long> blockedIntersectionIds = filter.getBlockedIntersectionIds();

    if (spatMsg.getIntersections() != null && !spatMsg.getIntersections().isEmpty()) {
      Long intersectionId = spatMsg.getIntersections().get(0).getId().getId().getValue();
      if (blockedIntersectionIds != null && blockedIntersectionIds.contains(intersectionId)) {
        return false;
      }
      if (allowedIntersectionIds == null || allowedIntersectionIds.isEmpty()) {
        return true;
      }
      return allowedIntersectionIds.contains(intersectionId);
    }
    return false;
  }

  private Optional<MqttBrokerDepositors> brokerDepositors(String provider) {
    return Optional
        .ofNullable(mqttBrokers.getOrDefault(provider, mqttBrokers.get(DEFAULT_PROFILE)))
        .map(MqttBrokerProfile::getDepositors);
  }

  private static DepositorProperties depositorPropertiesForKind(MqttBrokerDepositors d,
      String kind) {
    if (d == null || kind == null) {
      return null;
    }
    return switch (kind) {
      case "bsm" -> d.getBsm();
      case "psm" -> d.getPsm();
      case "spat" -> d.getSpat();
      case "tim" -> d.getTim();
      case "map" -> d.getMap();
      case "sdsm" -> d.getSdsm();
      case "geohash" -> d.getGeohash();
      default -> null;
    };
  }
}
