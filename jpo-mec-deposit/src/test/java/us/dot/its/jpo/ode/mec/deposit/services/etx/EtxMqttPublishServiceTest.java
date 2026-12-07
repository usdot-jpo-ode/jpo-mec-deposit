package us.dot.its.jpo.ode.mec.deposit.services.etx;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.mockStatic;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.springframework.integration.mqtt.core.ClientManager;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import us.dot.its.jpo.ode.mec.deposit.etx.mqtt.EtxMqttProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.partner.PartnerApiProperties;
import us.dot.its.jpo.ode.mec.deposit.etx.EtxUtil;
import us.dot.its.jpo.ode.mec.deposit.models.etx.partner.RegistrationConfiguration;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishService;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.EtxMqttClientInfo;

@ExtendWith(MockitoExtension.class)
class EtxMqttPublishServiceTest {

  @Mock
  private MessageChannel mqttOutboundChannel;

  @Mock
  private EtxMqttProperties mqttProperties;

  @Mock
  private PartnerApiProperties partnerApiProperties;

  private MeterRegistry meterRegistry;
  private EtxMqttPublishService service;
  private MockedStatic<EtxUtil> mockedEtxUtil;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    when(mqttProperties.getMaxMessagesPerSecond()).thenReturn(100);
    when(mqttProperties.isRequireSessionId()).thenReturn(true);
    // Mock partnerApiProperties to return a valid certificate path
    when(partnerApiProperties.getCertificatePath()).thenReturn("src/test/resources/certs");

    // Create mocked static for EtxUtil
    mockedEtxUtil = mockStatic(EtxUtil.class);

    // Mock the readConfigFile method to return a valid config with session ID
    RegistrationConfiguration mockConfig = new RegistrationConfiguration();
    EtxMqttClientInfo mockSessionInfo = new EtxMqttClientInfo();
    mockSessionInfo.setSessionId(0L);
    mockConfig.setEtxSessionID(mockSessionInfo);
    mockedEtxUtil.when(() -> EtxUtil.readConfigFile(any(String.class))).thenReturn(mockConfig);

    service = new EtxMqttPublishService(mqttOutboundChannel, partnerApiProperties, mqttProperties,
        meterRegistry);
    // @PostConstruct does not run in plain unit tests; load session ID from mocked config
    service.init();
  }

  @AfterEach
  void tearDown() {
    if (mockedEtxUtil != null) {
      mockedEtxUtil.close();
    }
  }

  @Test
  void publishAsn1Bytes_SuccessfulPublish() {
    // Arrange
    byte[] testBytes = "test message".getBytes();
    String topic = "test/topic";
    when(mqttOutboundChannel.send(any(Message.class), anyLong())).thenReturn(true);

    // Act
    service.publishAsn1Bytes(topic, testBytes, false);

    // Assert
    ArgumentCaptor<Message<?>> messageCaptor = ArgumentCaptor.forClass(Message.class);
    verify(mqttOutboundChannel).send(messageCaptor.capture(), eq(500L));

    Message<?> capturedMessage = messageCaptor.getValue();
    assertArrayEquals(testBytes, (byte[]) capturedMessage.getPayload());
    assertEquals(topic, capturedMessage.getHeaders().get("mqtt_topic"));
    assertEquals(false, capturedMessage.getHeaders().get("mqtt_retained"));
    assertEquals(0, capturedMessage.getHeaders().get("mqtt_qos"));
  }

  @Test
  void publishAsn1Bytes_FailedPublish() {
    // Arrange
    byte[] testBytes = "test message".getBytes();
    String topic = "test/topic";
    when(mqttOutboundChannel.send(any(Message.class), anyLong())).thenReturn(false);

    // Act & Assert
    assertThrows(RuntimeException.class, () -> service.publishAsn1Bytes(topic, testBytes, false));
  }

  @Test
  void publishAsn1Bytes_ExceedsRateLimit() {
    // Arrange
    byte[] testBytes = "test message".getBytes();
    String topic = "test/topic";
    when(mqttOutboundChannel.send(any(Message.class), anyLong())).thenReturn(true);

    // Act - Try to publish messages faster than the rate limit
    int attempts = 150; // Try more than the rate limit
    int expectedSuccesses = 100; // Should match maxMessagesPerSecond

    for (int i = 0; i < attempts; i++) {
      service.publishAsn1Bytes(topic, testBytes, false);
    }

    // Assert
    // Verify that only maxMessagesPerSecond messages were actually sent
    verify(mqttOutboundChannel, times(expectedSuccesses)).send(any(Message.class), anyLong());

    // Verify rate limit metric was incremented for the excess messages
    assertEquals(attempts - expectedSuccesses,
        meterRegistry.counter("mec-deposit.etx.mqtt.ratelimit.skipped").count());
  }

  @Test
  void publishAsn1Bytes_clientNotConnected_throwsBeforeSend() {
    IMqttAsyncClient client = mock(IMqttAsyncClient.class);
    when(client.isConnected()).thenReturn(false);
    @SuppressWarnings("unchecked")
    ClientManager<IMqttAsyncClient, MqttConnectOptions> manager = mock(ClientManager.class);
    when(manager.getClient()).thenReturn(client);
    EtxMqttPublishService disconnected = new EtxMqttPublishService(mqttOutboundChannel,
        partnerApiProperties, mqttProperties, meterRegistry, manager);
    disconnected.init();

    assertThrows(IllegalStateException.class,
        () -> disconnected.publishAsn1Bytes("test/topic", new byte[] {1}, false));
    verify(mqttOutboundChannel, never()).send(any(Message.class), anyLong());
  }

  @Test
  void publishAsn1Bytes_ChannelThrowsException() {
    // Arrange
    byte[] testBytes = "test message".getBytes();
    String topic = "test/topic";
    when(mqttOutboundChannel.send(any(Message.class), anyLong()))
        .thenThrow(new RuntimeException("Channel error"));

    // Act & Assert
    assertThrows(RuntimeException.class, () -> service.publishAsn1Bytes(topic, testBytes, false));
  }
}
