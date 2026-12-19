package us.dot.its.jpo.ode.mec.deposit.services.depositors.mqtt;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties.MecDepositMetrics;
import us.dot.its.jpo.ode.mec.deposit.MecDepositProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxClientSubType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxClientType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.EtxMessageType;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.EtxMqttMessageFormat;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.MqttFanoutPublishResult;
import us.dot.its.jpo.ode.mec.deposit.provider.MessageNotSentException;
import us.dot.its.jpo.ode.mec.deposit.services.etx.EtxRegistrationRefreshService;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.utils.mqtt.EtxMqttTopicBuilder;
import us.dot.its.jpo.ode.model.OdeMessageFrameData;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class BsmMqttDepositorTest {

  @Mock
  private MecDepositProperties mecDepositProperties;

  @Mock
  private EtxProperties etxProperties;

  @Mock
  private EtxMqttProperties mqttProperties;

  @Mock
  private EtxMqttPublishService mqttService;

  @Mock
  private KafkaTemplate<String, String> kafkaTemplate;

  @Mock
  private Timer timer;

  @Mock
  private Counter counter;

  private MeterRegistry registry;
  private BsmMqttDepositor depositor;
  private ObjectMapper objectMapper;
  private String sampleBsmJson;

  private MockedStatic<EtxMqttTopicBuilder> mockedTopicBuilder;

  @BeforeEach
  void setUp() throws IOException, URISyntaxException {
    registry = new SimpleMeterRegistry();

    MecDepositMetrics metrics = new MecDepositMetrics();
    metrics.setKafkaTopic("test-metrics-topic");
    metrics.setEnabled(true);
    when(mecDepositProperties.getMetrics()).thenReturn(metrics);

    int staleMessageThreshold = 5000;
    when(etxProperties.resolveStaleMessageThresholdMs()).thenReturn(staleMessageThreshold);
    when(etxProperties.isMqttDepositorEnabled(any(), anyString())).thenReturn(true);
    when(etxProperties.getClientType()).thenReturn(EtxClientType.SOFTWARE);
    when(etxProperties.getClientSubType()).thenReturn(EtxClientSubType.APPLICATION);

    when(mqttProperties.getPrecision()).thenReturn(7);
    when(mqttProperties.getVendor()).thenReturn("test-vendor");
    when(mqttProperties.getMessageFormat()).thenReturn(EtxMqttMessageFormat.J2735);

    depositor = new BsmMqttDepositor(mecDepositProperties, etxProperties, mqttProperties,
        mqttService, registry, kafkaTemplate);
    objectMapper = new ObjectMapper();

    sampleBsmJson = new String(Files.readAllBytes(Paths.get(
        getClass().getClassLoader().getResource("sample_messages/sample-ode-bsm.json").toURI())));

    mockedTopicBuilder = Mockito.mockStatic(EtxMqttTopicBuilder.class);
    mockedTopicBuilder.when(() -> EtxMqttTopicBuilder.buildRegionalTopic(any(EtxMessageType.class),
        anyDouble(), anyDouble(), anyInt(), anyString(), any(EtxMqttMessageFormat.class),
        eq(EtxClientType.SOFTWARE), eq(EtxClientSubType.APPLICATION))).thenReturn("test-topic");
  }

  @AfterEach
  void tearDown() {
    if (mockedTopicBuilder != null) {
      mockedTopicBuilder.close();
    }
  }

  @Test
  void testBsmDepositListener() throws JsonProcessingException {
    OdeMessageFrameData bsmData = objectMapper.readValue(sampleBsmJson, OdeMessageFrameData.class);
    String currentTime =
        LocalDateTime.now(ZoneOffset.UTC).atZone(ZoneOffset.UTC).toInstant().toString();
    bsmData.getMetadata().setOdeReceivedAt(currentTime);
    String message = objectMapper.writeValueAsString(bsmData);

    depositor.bsmDepositListener(message);

    verify(mqttService).publishAsn1Bytes(eq("test-topic"), any(byte[].class), eq(false));
    verify(kafkaTemplate).send(eq("test-metrics-topic"), anyString());
  }

  @Test
  void testBsmDepositListenerWithGeoRoutedFormat() throws JsonProcessingException {
    String currentTime = LocalDateTime.now(ZoneOffset.UTC)
        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"));
    OdeMessageFrameData bsmData = objectMapper.readValue(sampleBsmJson, OdeMessageFrameData.class);
    bsmData.getMetadata().setOdeReceivedAt(currentTime);
    String message = objectMapper.writeValueAsString(bsmData);

    when(mqttProperties.getMessageFormat()).thenReturn(EtxMqttMessageFormat.J2735_GR);

    depositor.bsmDepositListener(message);

    verify(mqttService).publishAsn1Bytes(eq("test-topic"), any(byte[].class), eq(false));
    verify(kafkaTemplate).send(eq("test-metrics-topic"), anyString());
  }

  @Test
  void testBsmDepositListener_StaleMessage() throws JsonProcessingException {
    OdeMessageFrameData bsmData = objectMapper.readValue(sampleBsmJson, OdeMessageFrameData.class);
    bsmData.getMetadata().setOdeReceivedAt("2020-01-01T00:00:00.000Z");
    String message = objectMapper.writeValueAsString(bsmData);

    depositor.bsmDepositListener(message);

    verify(mqttService, never()).publishAsn1Bytes(anyString(), any(byte[].class), eq(false));

    double staleCount =
        registry.get("mec-deposit.etx.mqtt.stale").tag("message.type", "BSM").counter().count();
    assert (staleCount > 0);
  }

  @Test
  void testBsmDepositListener_HandlesException() throws JsonProcessingException {
    OdeMessageFrameData bsmData = objectMapper.readValue(sampleBsmJson, OdeMessageFrameData.class);
    String currentTime = LocalDateTime.now(ZoneOffset.UTC)
        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"));
    bsmData.getMetadata().setOdeReceivedAt(currentTime);
    String message = objectMapper.writeValueAsString(bsmData);

    doThrow(new RuntimeException("MQTT publish failed")).when(mqttService)
        .publishAsn1Bytes(anyString(), any(byte[].class), eq(false));

    depositor.bsmDepositListener(message);

    verify(kafkaTemplate).send(eq("test-metrics-topic"),
        argThat(metricsJson -> metricsJson.contains("\"success\":false")
            && metricsJson.contains("\"errorMessage\":\"MQTT publish failed\"")));

    double errorCount =
        registry.get("mec-deposit.etx.mqtt.error").tag("message.type", "BSM").counter().count();
    assert (errorCount > 0);
  }

  @Test
  void messageNoProviderPublishesIsSkippedNotFailed() {
    ReflectionTestUtils.invokeMethod(depositor, "handleResult",
        new MqttFanoutPublishResult(Set.of(), Set.of(), Map.of()), Instant.now().toString(),
        LocalDateTime.now(), "00", EtxMessageType.BSM);
    verifyNoInteractions(kafkaTemplate);
  }

  @Test
  void onlyEtxResultsAffectRegistrationRecovery() {
    EtxRegistrationRefreshService refresh = mock(EtxRegistrationRefreshService.class);
    ReflectionTestUtils.setField(depositor, "refreshService", refresh);
    report(Set.of("AV"), Map.of());
    verifyNoInteractions(refresh);
    report(Set.of("ETX"), Map.of("AV", "disconnected"));
    verify(refresh).recordSuccess();
    report(Set.of("AV"), Map.of("ETX", "disconnected"));
    verify(refresh).recordFailure();
    report(Set.of(), Map.of("ETX", "disconnected", "AV", "disconnected"));
    verify(refresh, times(2)).recordFailure();
    verifyNoMoreInteractions(refresh);
  }

  private void report(Set<String> targets, Map<String, String> failures) {
    ReflectionTestUtils.invokeMethod(depositor, "handleResult",
        new MqttFanoutPublishResult(targets, Set.of("topic"), failures),
        Instant.now().toString(), LocalDateTime.now(), "00", EtxMessageType.BSM);
  }

  @Test
  void droppedMessageIsReportedAsNotSent() throws JsonProcessingException {
    OdeMessageFrameData bsmData = objectMapper.readValue(sampleBsmJson, OdeMessageFrameData.class);
    bsmData.getMetadata().setOdeReceivedAt(Instant.now().toString());
    doThrow(new MessageNotSentException("rate_limit")).when(mqttService)
        .publishAsn1Bytes(anyString(), any(byte[].class), eq(false));
    EtxRegistrationRefreshService refreshService = mock(EtxRegistrationRefreshService.class);
    ReflectionTestUtils.setField(depositor, "refreshService", refreshService);

    depositor.bsmDepositListener(objectMapper.writeValueAsString(bsmData));

    ArgumentCaptor<String> sent = ArgumentCaptor.forClass(String.class);
    verify(kafkaTemplate).send(eq("test-metrics-topic"), sent.capture());
    assertTrue(sent.getValue().contains("\"success\":false"));
    assertTrue(sent.getValue().contains("Not sent: ETX rate_limit"));
    verifyNoInteractions(refreshService);
  }
}
