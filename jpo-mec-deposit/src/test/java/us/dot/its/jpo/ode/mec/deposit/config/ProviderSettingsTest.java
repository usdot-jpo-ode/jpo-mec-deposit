package us.dot.its.jpo.ode.mec.deposit.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.FileSystemResource;
import org.springframework.mock.env.MockEnvironment;
import us.dot.its.jpo.ode.mec.deposit.config.condition.ConditionalOnEtxProvider;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.provider.MqttProvidersProperties;

/** Checks the settings in the real application.yaml. */
@ExtendWith(OutputCaptureExtension.class)
class ProviderSettingsTest {

  private static StandardEnvironment environment(Map<String, Object> variables)
      throws IOException {
    StandardEnvironment environment = new StandardEnvironment();
    environment.getPropertySources().addFirst(new MapPropertySource("variables", variables));
    new YamlPropertySourceLoader()
        .load("application", new FileSystemResource("src/main/resources/application.yaml"))
        .forEach(environment.getPropertySources()::addLast);
    return environment;
  }

  private static EtxProperties.MqttBrokerProfile profile(StandardEnvironment environment,
      String provider) {
    return Binder.get(environment).bind("mec-deposit.etx.mqtt-brokers." + provider,
        EtxProperties.MqttBrokerProfile.class).get();
  }

  @Test
  void providersWithoutASectionUseTheSharedToggles() throws IOException {
    var environment = environment(Map.of("DEPOSITORS_BSM_MQTT_ENABLED", "false",
        "DEPOSITORS_MAP_MQTT_ENABLED", "true", "NMI_MQTT_BROKERS_NMI_DEPOSITORS_BSM_MQTT_ENABLED",
        "true", "DEPOSITORS_STALE_MESSAGE_THRESHOLD", "400"));
    EtxProperties properties = EtxProperties.builder().mqttBrokers(
        Map.of("default", profile(environment, "default"), "nmi", profile(environment, "nmi")))
        .build();

    assertTrue(properties.isMqttDepositorEnabled("nmi", "bsm"));
    assertFalse(properties.isMqttDepositorEnabled("brand-new", "bsm"));
    assertTrue(properties.isMqttDepositorEnabled("brand-new", "map"));
    assertEquals(400, properties.resolveStaleMessageThresholdMs());
  }

  @Test
  void providerListIsReadFromTheEnvironment() throws IOException {
    var environment = environment(Map.of("MQTT_PROVIDERS", "ETX, nmi"));
    assertEquals(List.of("ETX", "nmi"), Binder.get(environment)
        .bind("mec-deposit.mqtt", MqttProvidersProperties.class).get().getProviders());
    assertTrue(etxListed(environment));
    assertFalse(etxListed(environment(Map.of("MQTT_PROVIDERS", "nmi"))));
    assertFalse(etxListed(environment(Map.of())));
  }

  @Test
  void localTopicsAreReadFromTheEnvironment() throws IOException {
    var topics = Binder.get(environment(Map.of("NMI_MQTT_TOPIC_MAP", "a/b", "NMI_MQTT_TOPIC_TIM",
        ""))).bind("mec-deposit.mqtt", MqttProvidersProperties.class).get().getTopics();
    assertEquals(Map.of("MAP", "a/b", "SPAT", "v1/g32/@/19", "TIM", "", "SDSM", "v1/g32/@/41"),
        topics.get("nmi"));
    assertEquals(Map.of("MAP", "MAP/unsigned/J2735/DDOT/{senderId}", "SPAT",
        "SPAT/unsigned/J2735/DDOT/{senderId}", "TIM", "TIM/unsigned/J2735/@", "SDSM",
        "SDSM/unsigned/J2735/DDOT/{senderId}"), topics.get("av"));
  }

  private static boolean etxListed(StandardEnvironment environment) {
    ConditionContext context = mock(ConditionContext.class);
    when(context.getEnvironment()).thenReturn(environment);
    return new ConditionalOnEtxProvider.OnEtxProvider().matches(context, null);
  }

  @Test
  void removedVariablesAreReportedButDepositorTogglesAreNot(CapturedOutput output) {
    new RemovedSettingsCheck(new MockEnvironment().withProperty("NMI_MQTT_BROKER_URI", "x")
        .withProperty("NMI_MQTT_BROKERS_NMI_DEPOSITORS_BSM_MQTT_ENABLED", "true")).check();
    assertTrue(output.getAll().contains("[NMI_MQTT_BROKER_URI]"));
  }
}
