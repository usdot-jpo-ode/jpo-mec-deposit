package us.dot.its.jpo.ode.mec.deposit.config.condition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.mock.env.MockEnvironment;

class OnAnyMqttBrokerMqttDepositorEnabledConditionTest {
  private final MockEnvironment environment = new MockEnvironment();

  private boolean matches() {
    ConditionContext context = mock(ConditionContext.class);
    AnnotatedTypeMetadata metadata = mock(AnnotatedTypeMetadata.class);
    when(context.getEnvironment()).thenReturn(environment);
    when(metadata.getAnnotationAttributes(ConditionalOnAnyMqttBrokerMqttDepositor.class.getName()))
        .thenReturn(Map.of("value", "psm"));
    return new OnAnyMqttBrokerMqttDepositorEnabledCondition().matches(context, metadata);
  }

  private void setAll(String value) {
    for (String profile : new String[] {"default", "etx", "nmi", "av", "mb"}) {
      set(profile, value);
    }
  }

  private void set(String profile, String value) {
    environment.setProperty(
        "mec-deposit.etx.mqtt-brokers." + profile + ".depositors.psm.mqtt.enabled", value);
  }

  @Test
  void matchesWhenSharedPsmEnvTrueDespiteBlankBrokerProperty() {
    setAll("");
    environment.setProperty("ETX_DEPOSITORS_PSM_MQTT_ENABLED", "True");
    assertTrue(matches());
  }

  @Test
  void doesNotMatchWhenSharedAndBrokerPropertiesDisabled() {
    setAll("false");
    assertFalse(matches());
  }

  @ParameterizedTest
  @ValueSource(strings = {"default", "etx", "nmi", "av", "mb"})
  void matchesWhenAnyProfileEnablesIt(String profile) {
    setAll("false");
    set(profile, "true");
    assertTrue(matches());
  }

  @Test
  void matchesWhenAProviderWithoutAFixedProfileEnablesIt() {
    setAll("false");
    set("brand-new", "true");
    assertTrue(matches());
  }

  @Test
  void profilesAreTheDefaultAndEveryConfiguredProvider() {
    set("etx", "false");
    set("brand-new", "true");
    assertEquals(Set.of("default", "etx", "brand-new"),
        OnAnyMqttBrokerMqttDepositorEnabledCondition.profiles(environment));
  }
}
