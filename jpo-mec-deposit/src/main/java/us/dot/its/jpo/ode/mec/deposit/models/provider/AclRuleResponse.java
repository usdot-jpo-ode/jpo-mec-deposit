package us.dot.its.jpo.ode.mec.deposit.models.provider;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

/**
 * One entry of {@code GET /prd/v3/providers/{key}/acl-rules}. Here {@code key} identifies
 * the provider (e.g. {@code av}), shared by all its rules.
 *
 * @param publish topic patterns that may be published to; a level can list alternatives, as in
 *        {@code v1/g32/@/20|32}
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record AclRuleResponse(Geohash geohash, List<String> publish) {

  /** How to expand the geohash symbol in the rule's topics. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Geohash(String symbol, Integer publishPrecision) {
  }

  /** Whether the rule allows publishing to the message topic. */
  public boolean allowsPublish(String topic) {
    return topic != null && publish != null
        && publish.stream().anyMatch(pattern -> covers(pattern, topic));
  }

  private static boolean covers(String pattern, String topic) {
    String[] patternLevels = pattern.split("/", -1);
    String[] levels = topic.split("/", -1);
    for (int i = 0; i < patternLevels.length; i++) {
      if (patternLevels[i].equals("#")) {
        return true;
      }
      if (i >= levels.length || !patternLevels[i].equals("+")
          && !List.of(patternLevels[i].split("\\|")).contains(levels[i])) {
        return false;
      }
    }
    return patternLevels.length == levels.length;
  }
}
