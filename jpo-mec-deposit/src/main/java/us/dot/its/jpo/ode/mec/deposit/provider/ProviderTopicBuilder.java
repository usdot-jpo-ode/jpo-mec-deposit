package us.dot.its.jpo.ode.mec.deposit.provider;

import ch.hsr.geohash.GeoHash;
import java.util.Optional;
import java.util.regex.Pattern;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse.Geohash;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;

/**
 * Builds publish topics from the API's topic templates.
 */
public final class ProviderTopicBuilder {
  private static final String DEFAULT_SYMBOL = "@";
  /**
   * A literal topic level replaced by the message's packet ID, so each TIM gets its own retained
   * topic. The API rejects undefined {@code {name}} variables, so this is a plain level.
   */
  public static final String PACKET_ID_LEVEL = "packetId";
  /** Replaces {@link #PACKET_ID_LEVEL} when the message has no packet ID. */
  public static final String NO_PACKET_ID = "none";
  private static final int DEFAULT_PRECISION = 7;
  private static final Pattern NOT_PUBLISHABLE = Pattern.compile("[{}@|+#]|//|^/|/$|^$");

  private ProviderTopicBuilder() {}

  /**
   * Fills in a topic template: the geohash symbol becomes the target's geohash with its characters
   * separated by {@code /}.
   *
   * @return the topic, or empty if the template needs a location the target lacks or the result isn't
   *         a topic that can be published to
   */
  public static Optional<String> build(MessageTopic template, MessageTarget target) {
    return build(template, target, null);
  }

  /**
   * Like {@link #build(MessageTopic, MessageTarget)}, also replacing a {@code packetId} level with
   * {@code packetId}, or with {@code none} if it is null.
   */
  public static Optional<String> build(MessageTopic template, MessageTarget target,
      @Nullable String packetId) {
    if (template.topic() == null) {
      return Optional.empty();
    }
    Geohash geohash = template.geohash();
    String symbol = geohash == null || geohash.symbol() == null ? DEFAULT_SYMBOL : geohash.symbol();
    int precision = geohash == null || geohash.publishPrecision() == null ? DEFAULT_PRECISION
        : geohash.publishPrecision();

    String[] levels = template.topic().split("/", -1);
    for (int i = 0; i < levels.length; i++) {
      String resolved = resolveLevel(levels[i], template, target, symbol, precision, packetId);
      if (resolved == null) {
        return Optional.empty();
      }
      levels[i] = resolved;
    }
    String topic = String.join("/", levels);
    return NOT_PUBLISHABLE.matcher(topic).find() ? Optional.empty() : Optional.of(topic);
  }

  private static @Nullable String resolveLevel(String level, MessageTopic template,
      MessageTarget target, String symbol, int precision, @Nullable String packetId) {
    if (level.equals(symbol)) {
      return geohashPath(target, precision);
    }
    if ("MAP".equals(template.messageType()) && level.equals("mapDeploymentId")) {
      // Direct MAP feeds are live only. Never let them replace stored geometry.
      return target.mapDeploymentId() > 0 ? Long.toString(target.mapDeploymentId()) : "live";
    }
    if (level.equals(PACKET_ID_LEVEL)) {
      return packetId == null ? NO_PACKET_ID : packetId;
    }
    return level;
  }

  private static String geohashPath(MessageTarget target, int precision) {
    String geohash;
    if (StringUtils.hasText(target.geohash())) {
      geohash = target.geohash().trim();
    } else if (target.latitude() != null && target.longitude() != null) {
      geohash = GeoHash
          .withCharacterPrecision(target.latitude(), target.longitude(), precision).toBase32();
    } else {
      return null;
    }
    return String.join("/", geohash.substring(0, Math.min(precision, geohash.length())).split(""));
  }
}
