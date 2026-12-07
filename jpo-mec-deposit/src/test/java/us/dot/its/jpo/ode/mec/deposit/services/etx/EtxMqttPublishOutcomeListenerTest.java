package us.dot.its.jpo.ode.mec.deposit.services.etx;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.integration.mqtt.event.MqttMessageSentEvent;
import org.springframework.integration.mqtt.support.MqttHeaders;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.support.ErrorMessage;
import us.dot.its.jpo.ode.mec.deposit.services.etx.mqtt.EtxMqttPublishOutcomeListener;
import us.dot.its.jpo.ode.mec.deposit.services.mqtt.MqttPublishHealthMonitor;

@ExtendWith(MockitoExtension.class)
class EtxMqttPublishOutcomeListenerTest {

  @Mock
  private MqttPublishHealthMonitor healthMonitor;

  @Mock
  private MqttMessageSentEvent sentEvent;

  @Test
  void sentEvent_recordsSuccess() {
    EtxMqttPublishOutcomeListener listener = new EtxMqttPublishOutcomeListener(healthMonitor);

    listener.onMqttMessageSent(sentEvent);

    verify(healthMonitor).recordSuccess();
  }

  @Test
  void disconnectedPublish_recordsFailure() {
    EtxMqttPublishOutcomeListener listener = new EtxMqttPublishOutcomeListener(healthMonitor);
    ErrorMessage errorMessage = new ErrorMessage(mqttFailure(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED));

    listener.onIntegrationError(errorMessage);
    listener.onIntegrationError(errorMessage);

    verify(healthMonitor, times(2)).recordFailure();
  }

  @Test
  void unrelatedError_isIgnored() {
    EtxMqttPublishOutcomeListener listener = new EtxMqttPublishOutcomeListener(healthMonitor);

    listener.onIntegrationError(new ErrorMessage(new IllegalStateException("other")));

    verify(healthMonitor, times(0)).recordFailure();
  }

  private static MessageHandlingException mqttFailure(int reasonCode) {
    Message<String> failed = MessageBuilder.withPayload("payload")
        .setHeader(MqttHeaders.TOPIC, "vzimp/1/Regional/TIM").build();
    return new MessageHandlingException(failed, "Failed to publish to MQTT",
        new MqttException(reasonCode));
  }
}
