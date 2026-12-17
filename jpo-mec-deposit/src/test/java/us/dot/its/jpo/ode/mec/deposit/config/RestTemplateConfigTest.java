package us.dot.its.jpo.ode.mec.deposit.config;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.web.client.RestTemplate;

class RestTemplateConfigTest {

  @Test
  void restTemplateConfiguresJsonConverterAndRequestFactories() throws IOException {
    RestTemplate template = new RestTemplateConfig().restTemplate();

    assertTrue(template.getMessageConverters().stream()
        .anyMatch(MappingJackson2HttpMessageConverter.class::isInstance));
    assertNotNull(template.getRequestFactory()
        .createRequest(URI.create("http://localhost:8080/prd/v3/providers"), HttpMethod.GET));
    assertNotNull(template.getRequestFactory()
        .createRequest(URI.create("http://localhost:8080/prd/v3/providers/etx/registration"),
            HttpMethod.POST));
  }
}
