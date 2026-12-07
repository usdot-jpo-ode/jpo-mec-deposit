package us.dot.its.jpo.ode.mec.deposit.provider;

import ch.hsr.geohash.GeoHash;
import java.util.Optional;
import java.util.regex.Pattern;
import org.springframework.util.StringUtils;
import us.dot.its.jpo.ode.mec.deposit.models.provider.AclRuleResponse.Geohash;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTarget;
import us.dot.its.jpo.ode.mec.deposit.models.provider.MessageTopicsResponse.MessageTopic;

/**
 * Builds publish topics from the API's topic templates.
 */
public final class ProviderTopicBuilder {
  private static final String DEFAULT_SYMBOL = "@";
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
    if (template.topic() == null) {
      return Optional.empty();
    }
    Geohash geohash = template.geohash();
    String symbol = geohash == null || geohash.symbol() == null ? DEFAULT_SYMBOL : geohash.symbol();
    int precision = geohash == null || geohash.publishPrecision() == null ? DEFAULT_PRECISION
        : geohash.publishPrecision();

    String[] levels = template.topic().split("/", -1);
    for (int i = 0; i < levels.length; i++) {
      if (levels[i].equals(symbol)) {
        String path = geohashPath(target, precision);
        if (path == null) {
          return Optional.empty();
        }
        levels[i] = path;
      }
    }
    String topic = String.join("/", levels);
    return NOT_PUBLISHABLE.matcher(topic).find() ? Optional.empty() : Optional.of(topic);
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
