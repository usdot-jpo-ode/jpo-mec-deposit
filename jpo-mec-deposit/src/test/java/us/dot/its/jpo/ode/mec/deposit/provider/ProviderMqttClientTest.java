package us.dot.its.jpo.ode.mec.deposit.provider;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

class ProviderMqttClientTest {
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

  private ProviderMqttClient client(int port, int rate) {
    return new ProviderMqttClient(ProviderMqttClient.Settings.builder().provider("av")
        .brokerUri("tcp://localhost:" + port).clientId("test-av").username("user-x")
        .password("pass-x").publishRate(rate).circuitBreakerFailureThreshold(2).build(), registry);
  }

  private double dropped(String reason) {
    Counter counter = registry.find("mec-deposit.provider.mqtt.dropped").tag("provider", "av")
        .tag("reason", reason).counter();
    return counter == null ? 0 : counter.count();
  }

  private static void await(BooleanSupplier condition) {
    Awaitility.await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(10))
        .until(condition::getAsBoolean);
  }

  /** The reason a message was dropped, or null if it was sent. */
  private static String publishFails(ProviderMqttClient client) {
    try {
      client.publish("a", new byte[] {1}, false);
      return null;
    } catch (MessageNotSentException e) {
      return e.getMessage();
    }
  }

  @Test
  void signsInAndPublishes() throws Exception {
    try (FakeBroker broker = new FakeBroker();
        ProviderMqttClient client = client(broker.port(), 100)) {
      byte[] connect = broker.next(1);
      String connectText = new String(connect, StandardCharsets.ISO_8859_1);
      assertTrue(connectText.contains("test-av"));
      assertTrue(connectText.contains("user-x"));
      assertTrue(connectText.contains("pass-x"));
      await(client::isConnected);

      client.publish("a/b", new byte[] {1, 2}, false);
      assertArrayEquals(new byte[] {0, 3, 'a', '/', 'b', 1, 2}, broker.next(3));
    }
  }

  @Test
  void countsMessagesRefusedByMqtt5Broker() throws Exception {
    var settings = ProviderMqttClient.Settings.builder().provider("av").clientId("test-av")
        .qos(1).publishRate(100).circuitBreakerFailureThreshold(1).mqttV5(true);
    try (FakeBroker broker = new FakeBroker(5); ProviderMqttClient client = new ProviderMqttClient(
        settings.brokerUri("tcp://localhost:" + broker.port()).build(), registry)) {
      assertEquals(5, broker.next(1)[6]);
      await(client::isConnected);

      client.publish("a/b", new byte[] {1}, false);
      await(() -> dropped("refused") == 1);

      // Refusals don't pause publishing.
      client.publish("a/b", new byte[] {1}, false);
      await(() -> dropped("refused") == 2);
    }
  }

  @Test
  void refusalsResetTheFailureCount() throws Exception {
    var settings = ProviderMqttClient.Settings.builder().provider("av").clientId("test-av")
        .qos(1).publishRate(100).circuitBreakerFailureThreshold(2).mqttV5(true);
    try (FakeBroker broker = new FakeBroker(5); ProviderMqttClient client = new ProviderMqttClient(
        settings.brokerUri("tcp://localhost:" + broker.port()).build(), registry)) {
      await(client::isConnected);
      for (int i = 1; i <= 3; i++) {
        // Wildcards aren't allowed when publishing, so this fails without reaching the broker.
        var e = assertThrows(MessageNotSentException.class,
            () -> client.publish("a/#", new byte[] {1}, false));
        assertEquals("error", e.getMessage());
        client.publish("a/b", new byte[] {1}, false);
        int refusals = i;
        await(() -> dropped("refused") == refusals);
      }
    }
  }

  @Test
  void tooManyUnconfirmedMessagesDoNotPausePublishing() throws Exception {
    var settings = ProviderMqttClient.Settings.builder().provider("av").clientId("test-av")
        .qos(1).publishRate(100).circuitBreakerFailureThreshold(1).mqttV5(true);
    // Allows one unconfirmed message and never confirms it.
    try (FakeBroker broker = new FakeBroker(5, 1); ProviderMqttClient client =
        new ProviderMqttClient(settings.brokerUri("tcp://localhost:" + broker.port()).build(),
            registry)) {
      await(client::isConnected);
      client.publish("a/b", new byte[] {1}, false);
      assertEquals("queue_full", publishFails(client));
      assertEquals("queue_full", publishFails(client));
      assertEquals(0, dropped("error"));
    }
  }

  @Test
  void sendsRetainedMessagesWithExpiryOverMqtt5() throws Exception {
    var settings = ProviderMqttClient.Settings.builder().provider("av").clientId("test-av")
        .qos(0).publishRate(100).circuitBreakerFailureThreshold(1).mqttV5(true);
    try (FakeBroker broker = new FakeBroker(5); ProviderMqttClient client = new ProviderMqttClient(
        settings.brokerUri("tcp://localhost:" + broker.port()).build(), registry)) {
      broker.next(1);
      await(client::isConnected);
      client.publish("a/b", new byte[] {9}, 1, true, 120L);
      byte[] publish = broker.next(3);
      // Retain flag, then topic, packet ID, and properties: message expiry (2) = 120.
      assertEquals(1, broker.lastFlags() & 1);
      assertArrayEquals(new byte[] {0, 3, 'a', '/', 'b'}, Arrays.copyOf(publish, 5));
      assertArrayEquals(new byte[] {5, 2, 0, 0, 0, 120, 9},
          Arrays.copyOfRange(publish, 7, publish.length));
    }
  }

  @Test
  void retainedBurstReachesBrokerAcrossRateWindows() throws Exception {
    var settings = ProviderMqttClient.Settings.builder().provider("av").clientId("test-av")
        .qos(0).publishRate(1).circuitBreakerFailureThreshold(1).mqttV5(true);
    try (FakeBroker broker = new FakeBroker(5); ProviderMqttClient client = new ProviderMqttClient(
        settings.brokerUri("tcp://localhost:" + broker.port()).build(), registry)) {
      broker.next(1);
      await(client::isConnected);
      for (int i = 0; i < 3; i++) {
        try {
          client.publish("cell/" + i, new byte[] {(byte) i}, 0, true, 60L);
        } catch (MessageNotSentException e) {
          assertEquals("rate_limit", e.getMessage());
        }
      }
      for (int i = 0; i < 3; i++) {
        byte[] packet = broker.next(3);
        assertEquals(i, packet[packet.length - 1]);
      }
    }
  }

  @Test
  void dropsMessagesOverTheRateLimit() throws Exception {
    try (FakeBroker broker = new FakeBroker();
        ProviderMqttClient client = client(broker.port(), 1)) {
      await(client::isConnected);
      int notSent = 0;
      for (int i = 0; i < 20; i++) {
        notSent += publishFails(client) == null ? 0 : 1;
      }
      assertEquals(notSent, dropped("rate_limit"));
      assertTrue(dropped("rate_limit") >= 18);
    }
  }

  @Test
  void clearingARetainedMessageIsNotRateLimited() throws Exception {
    try (FakeBroker broker = new FakeBroker();
        ProviderMqttClient client = client(broker.port(), 1)) {
      await(client::isConnected);
      for (int i = 0; i < 5; i++) {
        client.publish("a/b", new byte[0], 0, true, null);
      }
      assertEquals(0, dropped("rate_limit"));
    }
  }

  @Test
  void pausesAfterRepeatedFailures() throws Exception {
    int unusedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      unusedPort = socket.getLocalPort();
    }
    try (ProviderMqttClient client = client(unusedPort, 100)) {
      assertEquals("disconnected", publishFails(client));
      assertEquals("disconnected", publishFails(client));
      assertEquals("circuit_open", publishFails(client));
      assertEquals(2, dropped("disconnected"));
      assertEquals(1, dropped("circuit_open"));
      assertFalse(client.isConnected());
    }
  }

  @Test
  void invalidUriIsReportedWithoutCredentials() {
    var settings = ProviderMqttClient.Settings.builder().provider("av").brokerUri("bad://x")
        .clientId("c").username("user-x").password("pass-x").build();
    var e = assertThrows(IllegalStateException.class,
        () -> new ProviderMqttClient(settings, registry));
    assertEquals("Cannot create the MQTT client for provider av", e.getMessage());
    assertFalse(settings.toString().contains("-x"));
  }

  @Test
  void invalidTopicRecordsErrorDropAndBrokerCloseDisconnects() throws Exception {
    try (FakeBroker broker = new FakeBroker();
        ProviderMqttClient client = client(broker.port(), 100)) {
      await(client::isConnected);

      var e = assertThrows(MessageNotSentException.class,
          () -> client.publish("bad/#", new byte[] {1}, false));
      assertEquals("error", e.getMessage());
      assertEquals(1, dropped("error"));

      broker.close();
      await(() -> !client.isConnected());
    }
  }

  /** Accepts connections and records the body of each packet by type. */
  private static final class FakeBroker implements AutoCloseable {
    private final ServerSocket server;
    private final BlockingQueue<byte[]> packets = new LinkedBlockingQueue<>();
    private final int version;
    private volatile int lastFlags;
    private final int receiveMaximum;
    private volatile Socket clientSocket;

    FakeBroker() throws IOException {
      this(4);
    }

    /** With version 5, refuses every message as not authorized. */
    FakeBroker(int version) throws IOException {
      this(version, 0);
    }

    /** With a receive maximum, limits unconfirmed messages to it and never confirms any. */
    FakeBroker(int version, int receiveMaximum) throws IOException {
      this.server = new ServerSocket(0, 5, InetAddress.getByName("localhost"));
      this.version = version;
      this.receiveMaximum = receiveMaximum;
      Thread thread = new Thread(this::serve);
      thread.setDaemon(true);
      thread.start();
    }

    /** The flags of the last packet received: for PUBLISH, DUP, QoS and RETAIN. */
    int lastFlags() {
      return lastFlags;
    }

    int port() {
      return server.getLocalPort();
    }

    byte[] next(int type) throws InterruptedException {
      byte[] packet = packets.poll(10, TimeUnit.SECONDS);
      assertNotNull(packet);
      assertEquals(type, packet[0]);
      return Arrays.copyOfRange(packet, 1, packet.length);
    }

    private void serve() {
      try (Socket socket = server.accept()) {
        clientSocket = socket;
        DataInputStream in = new DataInputStream(socket.getInputStream());
        while (true) {
          int header = in.readUnsignedByte();
          int type = header >> 4;
          lastFlags = header & 0x0F;
          byte[] body = new byte[in.readUnsignedByte()];
          in.readFully(body);
          byte[] packet = new byte[body.length + 1];
          packet[0] = (byte) type;
          System.arraycopy(body, 0, packet, 1, body.length);
          packets.add(packet);
          if (type == 1) {
            socket.getOutputStream().write(connack());
          } else if (type == 3 && version == 5 && receiveMaximum == 0) {
            int id = 2 + body[1];
            socket.getOutputStream()
                .write(new byte[] {0x40, 4, body[id], body[id + 1], (byte) 0x87, 0});
          }
        }
      } catch (IOException e) {
        // Client disconnected.
      }
    }

    private byte[] connack() {
      if (version != 5) {
        return new byte[] {0x20, 2, 0, 0};
      }
      return receiveMaximum == 0 ? new byte[] {0x20, 3, 0, 0, 0}
          : new byte[] {0x20, 6, 0, 0, 3, 0x21, 0, (byte) receiveMaximum};
    }

    @Override
    public void close() throws IOException {
      Socket socket = clientSocket;
      if (socket != null) {
        socket.close();
      }
      server.close();
    }
  }
}
