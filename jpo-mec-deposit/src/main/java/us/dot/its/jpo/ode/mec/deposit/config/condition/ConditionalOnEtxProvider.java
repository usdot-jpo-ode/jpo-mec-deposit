package us.dot.its.jpo.ode.mec.deposit.config.condition;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.List;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.type.AnnotatedTypeMetadata;
import us.dot.its.jpo.ode.mec.deposit.models.provider.LoadedProvider;

/**
 * Matches when MQTT_PROVIDERS lists {@code etx}.
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Conditional(ConditionalOnEtxProvider.OnEtxProvider.class)
public @interface ConditionalOnEtxProvider {

  /** Reads the provider list from the environment. */
  class OnEtxProvider implements Condition {
    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return Binder.get(context.getEnvironment())
          .bind("mec-deposit.mqtt.providers", Bindable.listOf(String.class)).orElse(List.of())
          .stream().anyMatch(key -> LoadedProvider.ETX.equalsIgnoreCase(key.trim()));
    }
  }
}
