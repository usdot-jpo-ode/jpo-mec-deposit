package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Set;
import org.eclipse.paho.client.mqttv3.IMqttActionListener;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttActionListener;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClientException;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import us.dot.its.jpo.ode.mec.deposit.models.etx.mqtt.BrokerPublishPayload;
import us.dot.its.jpo.ode.mec.deposit.models.provider.ProviderResponse;

class MqttConnectionsTest {

  private static ProviderMqttClient.Settings settings(String uri) {
    return ProviderMqttClient.Settings.builder()
        .provider("av")
        .brokerUri(uri)
        .clientId("client-1")
        .username("user")
        .password("pass")
        .build();
  }

  @Test
  void invalidUriThrowsMqttConnectionException() {
    MqttConnection.Listener listener = mock(MqttConnection.Listener.class);
    assertThrows(MqttConnectionException.class,
        () -> new MqttV3Connection(settings("not-a-uri"), 10, listener));
    assertThrows(MqttConnectionException.class,
        () -> new MqttV5Connection(settings("not-a-uri"), listener));
  }

  @Test
  void v3LifecycleCallbacksAndErrorTranslation() throws Exception {
    org.eclipse.paho.client.mqttv3.MqttAsyncClient client =
        mock(org.eclipse.paho.client.mqttv3.MqttAsyncClient.class);
    org.eclipse.paho.client.mqttv3.IMqttToken token =
        mock(org.eclipse.paho.client.mqttv3.IMqttToken.class);
    when(client.connect(any())).thenReturn(token);
    when(client.disconnect(anyLong())).thenReturn(token);
    when(client.isConnected()).thenReturn(true, false);
    when(client.getPendingDeliveryTokens()).thenReturn(new IMqttDeliveryToken[2]);

    MqttConnection.Listener listener = mock(MqttConnection.Listener.class);
    final MqttV3Connection conn = new MqttV3Connection(client, settings("tcp://h:1883"), 10, listener);

    ArgumentCaptor<MqttCallbackExtended> cbCaptor =
        ArgumentCaptor.forClass(MqttCallbackExtended.class);
    verify(client).setCallback(cbCaptor.capture());
    MqttCallbackExtended cb = cbCaptor.getValue();
    cb.connectComplete(true, "tcp://h:1883");
    cb.connectionLost(new RuntimeException("boom"));
    cb.connectionLost(null);
    cb.messageArrived("t", null);
    cb.deliveryComplete(null);
    verify(listener).connected(true, "tcp://h:1883");
    verify(listener).connectionLost("boom");
    verify(listener).connectionLost(null);

    conn.connect();
    assertTrue(conn.isConnected());
    assertEquals(2, conn.pendingCount());

    conn.publish("a/b", new byte[] {1}, 1, false, null);
    ArgumentCaptor<IMqttActionListener> dlCaptor =
        ArgumentCaptor.forClass(IMqttActionListener.class);
    verify(client).publish(anyString(), any(byte[].class), anyInt(), anyBoolean(),
        isNull(), dlCaptor.capture());
    dlCaptor.getValue().onSuccess(token);
    dlCaptor.getValue().onFailure(token, new RuntimeException("fail"));
    verify(listener).published();
    verify(listener).failed();

    doThrow(new org.eclipse.paho.client.mqttv3.MqttException(
        org.eclipse.paho.client.mqttv3.MqttException.REASON_CODE_MAX_INFLIGHT))
        .when(client).publish(anyString(), any(byte[].class), anyInt(), anyBoolean(),
            isNull(), any());
    assertThrows(QueueFullException.class,
        () -> conn.publish("a/b", new byte[] {1}, 1, false, null));

    doThrow(new IllegalArgumentException("bad topic"))
        .when(client).publish(anyString(), any(byte[].class), anyInt(), anyBoolean(),
            isNull(), any());
    assertThrows(MqttConnectionException.class,
        () -> conn.publish("a/#", new byte[] {1}, 1, false, null));

    // isConnected() returns false on second call -> skips disconnect
    conn.close();
    verify(client, never()).disconnect(anyLong());
    verify(client).close(true);

    when(client.isConnected()).thenReturn(true);
    conn.close();
    verify(client).disconnect(anyLong());

    doThrow(new org.eclipse.paho.client.mqttv3.MqttException(1)).when(client).connect(any());
    assertThrows(MqttConnectionException.class, conn::connect);
  }

  @Test
  void v5LifecycleCallbacksRefusalCodesAndErrorTranslation() throws Exception {
    org.eclipse.paho.mqttv5.client.MqttAsyncClient client =
        mock(org.eclipse.paho.mqttv5.client.MqttAsyncClient.class);
    IMqttToken token = mock(IMqttToken.class);
    when(client.connect(any())).thenReturn(token);
    when(client.disconnect(anyLong())).thenReturn(token);
    when(client.isConnected()).thenReturn(true);
    when(client.getPendingTokens()).thenReturn(new IMqttToken[3]);

    MqttConnection.Listener listener = mock(MqttConnection.Listener.class);
    final MqttV5Connection conn = new MqttV5Connection(client, settings("tcp://h:1883"), listener);

    ArgumentCaptor<MqttCallback> cbCaptor = ArgumentCaptor.forClass(MqttCallback.class);
    verify(client).setCallback(cbCaptor.capture());
    MqttCallback cb = cbCaptor.getValue();
    cb.connectComplete(false, "tcp://h:1883");
    verify(listener).connected(false, "tcp://h:1883");

    MqttDisconnectResponse respReason = mock(MqttDisconnectResponse.class);
    when(respReason.getReasonString()).thenReturn("going away");
    cb.disconnected(respReason);
    verify(listener).connectionLost("going away");

    MqttDisconnectResponse respEx = mock(MqttDisconnectResponse.class);
    when(respEx.getException()).thenReturn(
        new org.eclipse.paho.mqttv5.common.MqttException(1));
    cb.disconnected(respEx);

    MqttDisconnectResponse respCode = mock(MqttDisconnectResponse.class);
    when(respCode.getReturnCode()).thenReturn(142);
    cb.disconnected(respCode);
    verify(listener).connectionLost("reason code 142");

    cb.mqttErrorOccurred(null);
    cb.messageArrived("t", null);
    cb.deliveryComplete(null);
    cb.authPacketArrived(0, null);

    conn.connect();
    assertTrue(conn.isConnected());
    assertEquals(3, conn.pendingCount());

    conn.publish("a/b", new byte[] {1}, 1, true, 60L);
    ArgumentCaptor<MqttActionListener> dlCaptor =
        ArgumentCaptor.forClass(MqttActionListener.class);
    verify(client).publish(anyString(), any(MqttMessage.class), isNull(), dlCaptor.capture());
    MqttActionListener dl = dlCaptor.getValue();

    IMqttToken okNull = mock(IMqttToken.class);
    dl.onSuccess(okNull);
    IMqttToken okZero = mock(IMqttToken.class);
    when(okZero.getReasonCodes()).thenReturn(new int[] {0});
    dl.onSuccess(okZero);

    int[] refusalCodes = {0x83, 0x87, 0x90, 0x97, 0x99, 0x9A};
    String[] expectedReasons = {
        "refused by the broker",
        "not authorized",
        "invalid topic",
        "quota exceeded",
        "invalid payload format",
        "reason code 0x9A"
    };
    for (int i = 0; i < refusalCodes.length; i++) {
      IMqttToken refused = mock(IMqttToken.class);
      when(refused.getReasonCodes()).thenReturn(new int[] {refusalCodes[i]});
      when(refused.getTopics()).thenReturn(i == 0 ? null : new String[] {"a/b"});
      dl.onSuccess(refused);
      verify(listener).refused(i == 0 ? null : "a/b", expectedReasons[i]);
    }
    dl.onFailure(token, new RuntimeException("net"));
    verify(listener).failed();

    doThrow(new org.eclipse.paho.mqttv5.common.MqttException(
        MqttClientException.REASON_CODE_MAX_INFLIGHT))
        .when(client).publish(anyString(), any(MqttMessage.class), isNull(), any());
    assertThrows(QueueFullException.class,
        () -> conn.publish("a/b", new byte[] {1}, 1, false, null));

    doThrow(new IllegalArgumentException("bad"))
        .when(client).publish(anyString(), any(MqttMessage.class), isNull(), any());
    assertThrows(MqttConnectionException.class,
        () -> conn.publish("a/b", new byte[] {1}, 1, false, null));

    conn.close();
    verify(client).disconnect(anyLong());
    verify(client).close(true);
  }

  @Test
  void providerResponseSixArgMqttAndBrokerPublishPayloadWithQos() {
    ProviderResponse.Mqtt mqtt =
        new ProviderResponse.Mqtt("STATIC", "h", "MQTT", 1883, false, "NONE");
    assertNull(mqtt.version());

    BrokerPublishPayload withQos =
        new BrokerPublishPayload(Set.of("t"), new byte[] {1}, 1, false, null, false, null);
    BrokerPublishPayload same =
        new BrokerPublishPayload(Set.of("t"), new byte[] {1}, 1, false, null, false, null);
    BrokerPublishPayload diffQos =
        new BrokerPublishPayload(Set.of("t"), new byte[] {1}, 0, false, null, false, null);
    assertEquals(withQos, same);
    assertEquals(withQos.hashCode(), same.hashCode());
    assertNotEquals(withQos, diffQos);
    assertTrue(withQos.toString().contains("qos=1"));
  }
}
