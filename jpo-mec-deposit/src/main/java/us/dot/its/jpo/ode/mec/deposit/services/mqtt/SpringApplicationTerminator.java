package us.dot.its.jpo.ode.mec.deposit.services.mqtt;

import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.stereotype.Component;

/**
 * Exits the Spring application and then the JVM so the Docker container stops.
 */
@Component
public class SpringApplicationTerminator implements ApplicationTerminator {
  private final ConfigurableApplicationContext applicationContext;

  public SpringApplicationTerminator(ConfigurableApplicationContext applicationContext) {
    this.applicationContext = applicationContext;
  }

  /**
   * Closes the Spring context, then stops the JVM with the given status.
   *
   * @param statusCode process exit status
   */
  @Override
  public void exit(int statusCode) {
    int exitCode = SpringApplication.exit(applicationContext, () -> statusCode);
    System.exit(exitCode);
  }
}
