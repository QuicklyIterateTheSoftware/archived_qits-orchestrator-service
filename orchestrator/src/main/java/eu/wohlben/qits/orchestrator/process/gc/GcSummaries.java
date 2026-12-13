package eu.wohlben.qits.orchestrator.process.gc;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The one human line each gc step leaves behind, read out of the peer's own answer.
 *
 * <p><b>Nothing here is computed twice.</b> Every figure is taken from the document that reports
 * it — a summary that re-derived "what would die" would be a second policy, and two policies in one
 * report is the mistake the whole design refuses. qits-artifacts' own {@code GcSummary} says the
 * same thing about the same numbers.
 *
 * <p><b>Every reader tolerates a missing field.</b> A peer that answered 200 with a shape this does
 * not recognise is a SUCCEEDED step with a thin caption, never a failed deletion: the response body
 * is stored whole beside it, so nothing is lost by a summary that cannot read it.
 */
final class GcSummaries {

  private GcSummaries() {}

  /** {@code images 43.5 GB (19.3 GB reclaimable), build cache 35.1 GB} */
  static String usage(JsonNode body) {
    if (body == null) {
      return "no usage figures in the answer";
    }
    JsonNode images = body.path("images");
    JsonNode cache = body.path("buildCache");
    return "images "
        + bytes(images.path("sizeBytes").asLong())
        + " ("
        + bytes(images.path("reclaimableBytes").asLong())
        + " reclaimable), build cache "
        + bytes(cache.path("sizeBytes").asLong());
  }

  /**
   * {@code store 51.2 GB (oci 50.7 GB, docs 164.2 MB, sboms 112.6 MB)} — the registry's own bytes.
   *
   * <p><b>The registry plane is invisible to the docker read beside it.</b> {@link #usage} is the
   * host's images, containers, volumes and buildkit cache; a registry blob is a row and a file that
   * belong to qits-artifacts, so a run measured only by {@code docker system df} reports a platform
   * that is not growing while the store behind it does. The 2026-09-04 storage incident was 50 GB
   * nobody's receipt showed.
   */
  static String storeUsage(JsonNode body) {
    if (body == null) {
      return "no store figures in the answer";
    }
    return "store "
        + bytes(body.path("diskTotalBytes").asLong())
        + " (oci "
        + bytes(body.path("ociUnionBytes").asLong())
        + ", docs "
        + bytes(body.path("docsBytes").asLong())
        + ", sboms "
        + bytes(body.path("sbomBytes").asLong())
        + ")";
  }

  /** {@code 51 repositories in the catalogue} — the iteration set of the branch sweep. */
  static String repositoryCatalogue(JsonNode body) {
    int repositories = body == null ? 0 : body.path("repositories").size();
    return repositories
        + (repositories == 1 ? " repository" : " repositories")
        + " in the catalogue";
  }

  /**
   * {@code removed 3 of 214 branches across 51 repositories (dry run), 1 error} — the sweep's own
   * count of what it deleted, or on a dry run would have.
   */
  static String branchesSweep(JsonNode body) {
    if (body == null) {
      return "no sweep report in the answer";
    }
    int removed = body.path("removed").size();
    int examined = body.path("branchesExamined").asInt();
    int repositories = body.path("repositoriesExamined").asInt();
    int errors = body.path("errors").size();
    return "removed "
        + removed
        + " of "
        + examined
        + " branches across "
        + repositories
        + " repositories"
        + (body.path("dryRun").asBoolean() ? " (dry run)" : "")
        + (errors == 0 ? "" : ", " + errors + (errors == 1 ? " error" : " errors"));
  }

  /** {@code 14 applications pinned} — the deployments pin answer. */
  static String deploymentPins(JsonNode body) {
    int applications = body == null ? 0 : body.path("pins").size();
    return applications + (applications == 1 ? " application pinned" : " applications pinned");
  }

  /**
   * {@code 412 manifest pins across 47 repositories} — the maintenance dependency-pin answer: what
   * repositories' mains still reference, which no deployment and no release date can say.
   */
  static String dependencyPins(JsonNode body) {
    int pins = body == null ? 0 : body.path("pins").size();
    int repositories = body == null ? 0 : body.path("repositories").size();
    return pins
        + (pins == 1 ? " manifest pin across " : " manifest pins across ")
        + repositories
        + (repositories == 1 ? " repository" : " repositories");
  }

  /**
   * {@code 2 launch images — what a workspace/editor start would pull today} — qits-workspaces'
   * own answer, read out of the config it is actually running with.
   */
  static String workspaceLaunchPins(JsonNode body) {
    return launchPins(body, "a workspace/editor start");
  }

  /**
   * {@code 2 launch images — what an agent/refinement start would pull today} — qits-projects'
   * own answer, on the same terms.
   */
  static String projectLaunchPins(JsonNode body) {
    return launchPins(body, "an agent/refinement start");
  }

  private static String launchPins(JsonNode body, String start) {
    int images = body == null ? 0 : body.path("pins").size();
    return images
        + (images == 1 ? " launch image — what " : " launch images — what ")
        + start
        + " would pull today";
  }

  /**
   * {@code 128 identities, 19.3 GB reclaimable, executable=true} — the artifacts plan answer, with
   * {@code ; 1 warning: maven-packages g:a:1} when the plan works around a broken item.
   */
  static String artifactsPlan(JsonNode body) {
    JsonNode summary = body == null ? null : body.get("summary");
    if (summary == null) {
      return "no plan summary in the answer";
    }
    String warnings = artifactsWarnings(body);
    return summary.path("identitiesCondemned").asInt()
        + " identities, "
        + text(summary, "reclaimable", bytes(summary.path("reclaimableBytes").asLong()))
        + " reclaimable, executable="
        + summary.path("executable").asBoolean()
        + (warnings == null ? "" : "; " + warnings);
  }

  /**
   * What a dry rehearsal fails on: the plan's {@code warnings}, or null when it has none. An answer
   * with no {@code warnings} field (the Java service, an older Go one) has none.
   */
  static String artifactsPlanProblems(JsonNode body) {
    return artifactsWarnings(body);
  }

  /**
   * {@code 91 blobs unlinked, 17.8 GB reclaimed} — the artifacts sweep answer, or {@code aborted:
   * …} when the run deleted nothing.
   *
   * <p><b>{@code aborted} is checked before {@code sweep} is read, never after.</b> qits-artifacts
   * answers an aborted sweep 200 with {@code aborted} set AND a {@code sweep} section present —
   * every figure in it zero, because the run never took a census — rather than omitting {@code
   * sweep}. A reader that only fell back to {@code aborted} when {@code sweep} was absent therefore
   * read the abort as "0 blobs unlinked, 0 B reclaimed": a real outcome rather than the aborted run
   * it was. {@code aborted} is the one field that answers the question, present or absent, and is
   * read first.
   */
  static String artifactsSweep(JsonNode body) {
    if (body == null) {
      return "no sweep outcome in the answer";
    }
    String aborted = text(body, "aborted", "");
    if (!aborted.isBlank()) {
      return "aborted: " + aborted;
    }
    JsonNode sweep = body.get("sweep");
    if (sweep == null) {
      return "no sweep outcome in the answer";
    }
    String problems = artifactsSweepProblems(body);
    return sweep.path("blobsUnlinked").asInt()
        + " blobs unlinked, "
        + bytes(sweep.path("bytesReclaimed").asLong())
        + " reclaimed"
        + (problems == null ? "" : "; " + problems);
  }

  /**
   * What fails the sweep step though it answered 200 (ticket qits-3560), or null: {@code aborted}
   * set, a type whose {@code types[].error} is set ({@code 1 type refused (maven-packages)}), or any
   * {@code warnings} ({@code 2 warnings: maven-packages g:a:1, oci-images app@sha256:…}). An aborted
   * run is named by its abort alone: every type then carries the same sentence. Every field may be
   * missing: the Java service and older Go ones send no {@code warnings}.
   */
  static String artifactsSweepProblems(JsonNode body) {
    if (body == null) {
      return null;
    }
    String aborted = text(body, "aborted", "");
    if (!aborted.isBlank()) {
      return "aborted: " + aborted;
    }
    List<String> problems = new ArrayList<>();
    List<String> refused = new ArrayList<>();
    for (JsonNode type : body.path("types")) {
      if (!text(type, "error", "").isBlank()) {
        refused.add(type.path("type").asText("?"));
      }
    }
    if (!refused.isEmpty()) {
      problems.add(
          refused.size()
              + (refused.size() == 1 ? " type refused (" : " types refused (")
              + String.join(", ", refused)
              + ")");
    }
    String warnings = artifactsWarnings(body);
    if (warnings != null) {
      problems.add(warnings);
    }
    return problems.isEmpty() ? null : String.join("; ", problems);
  }

  /**
   * {@code 2 warnings: maven-packages g:a:1, oci-images app@sha256:…} — the broken items
   * qits-artifacts repaired or worked around, at most {@value #NAMED_CLIENTS} named; null when there
   * are none. What was wrong and what was done is in the stored answer beside the line.
   */
  private static String artifactsWarnings(JsonNode body) {
    JsonNode warnings = body == null ? null : body.get("warnings");
    if (warnings == null || !warnings.isArray() || warnings.isEmpty()) {
      return null;
    }
    List<String> named = new ArrayList<>();
    for (JsonNode warning : warnings) {
      if (named.size() == NAMED_CLIENTS) {
        named.add("…");
        break;
      }
      named.add(warning.path("type").asText("?") + " " + warning.path("identity").asText("?"));
    }
    return warnings.size()
        + (warnings.size() == 1 ? " warning: " : " warnings: ")
        + String.join(", ", named);
  }

  /** {@code 12 images removed, 9.4 GB reclaimed, 61 kept} */
  static String images(JsonNode body) {
    if (body == null) {
      return "no image figures in the answer";
    }
    return body.path("removed").size()
        + " images removed, "
        + bytes(body.path("bytesReclaimed").asLong())
        + " reclaimed, "
        + body.path("kept").size()
        + " kept";
  }

  /**
   * {@code 4 volumes removed (anonymous 4), 125 kept (too-young 3, unmanaged 120, live-row 2) of 129
   * examined} — no bytes, because the peer reports none.
   *
   * <p><b>The counts are the peer's own</b> (qits-3713): qits-containers answers {@code
   * removedByReason}, {@code keptByReason} and {@code examined} beside its lists (qits-3711), and a
   * line that only counted the lists could not say why 120 volumes were left standing. A
   * qits-containers older than that answers the lists alone, and then the line is their lengths,
   * {@code 4 volumes removed, 9 kept}, exactly as before.
   */
  static String volumes(JsonNode body) {
    if (body == null) {
      return "no volume figures in the answer";
    }
    JsonNode examined = body.path("examined");
    return counted(body.path("removedByReason"), body.path("removed"))
        + " volumes removed"
        + reasons(body.path("removedByReason"))
        + ", "
        + counted(body.path("keptByReason"), body.path("kept"))
        + " kept"
        + reasons(body.path("keptByReason"))
        + (examined.isNumber() ? " of " + examined.asLong() + " examined" : "");
  }

  /** The sum of a by-reason count when the peer sent one, the list's length when it did not. */
  private static long counted(JsonNode byReason, JsonNode list) {
    if (!byReason.isObject()) {
      return list.size();
    }
    long total = 0;
    for (JsonNode count : byReason) {
      total += count.asLong();
    }
    return total;
  }

  /** {@code  (too-young 3, unmanaged 120)} in the peer's order, or nothing for no reasons. */
  private static String reasons(JsonNode byReason) {
    if (!byReason.isObject() || byReason.isEmpty()) {
      return "";
    }
    List<String> parts = new ArrayList<>();
    byReason.properties().forEach(e -> parts.add(e.getKey() + " " + e.getValue().asLong()));
    return " (" + String.join(", ", parts) + ")";
  }

  /** {@code host 12.6 GB reclaimed, 2 builders 3.1 GB reclaimed} */
  static String buildCache(JsonNode body) {
    if (body == null) {
      return "no build cache figures in the answer";
    }
    long host = body.path("host").path("reclaimedBytes").asLong();
    JsonNode builders = body.path("builders");
    long fromBuilders = 0;
    for (JsonNode builder : builders) {
      fromBuilders += builder.path("reclaimedBytes").asLong();
    }
    return "host "
        + bytes(host)
        + " reclaimed, "
        + builders.size()
        + (builders.size() == 1 ? " builder " : " builders ")
        + bytes(fromBuilders)
        + " reclaimed";
  }

  /**
   * {@code 12 tags decommissioned across 8 repositories (5 host, 7 twin); kept: newest 40,
   * pinnedVersion 6, gitlink 3, inFlight 1, young 2; 1 error} — qits-projects' own tag-decommission
   * sweep, across both the platform's git host and its backup twin.
   *
   * <p><b>{@code host}/{@code twin} count deleted TAGS, not repositories.</b> One decommissioned
   * tag can carry either flag, both, or (transiently, on a half-finished sweep an error recorded)
   * neither; the two numbers here are how many of the entries in {@code deleted} said so.
   */
  static String tagsSweep(JsonNode body) {
    if (body == null) {
      return "no tag-sweep report in the answer";
    }
    JsonNode deleted = body.path("deleted");
    int host = 0;
    int twin = 0;
    for (JsonNode tag : deleted) {
      if (tag.path("host").asBoolean()) {
        host++;
      }
      if (tag.path("twin").asBoolean()) {
        twin++;
      }
    }
    int repositories = body.path("repositories").asInt();
    int errors = body.path("errors").size();
    JsonNode kept = body.path("kept");
    return deleted.size()
        + (body.path("dryRun").asBoolean()
            ? " tags would be decommissioned across "
            : " tags decommissioned across ")
        + repositories
        + " repositories ("
        + host
        + " host, "
        + twin
        + " twin); kept: newest "
        + kept.path("newest").asInt()
        + ", pinnedVersion "
        + kept.path("pinnedVersion").asInt()
        + ", gitlink "
        + kept.path("gitlink").asInt()
        + ", inFlight "
        + kept.path("inFlight").asInt()
        + ", young "
        + kept.path("young").asInt()
        + "; "
        + errors
        + (errors == 1 ? " error" : " errors");
  }

  /**
   * {@code 14 service-client claims across 12 applications} — qits-deployments' idp-client claims:
   * the client ids some application's {@code idp:client} resource still holds.
   */
  static String idpClientClaims(JsonNode body) {
    JsonNode claims = body == null ? null : body.get("claims");
    int count = claims == null ? 0 : claims.size();
    Set<String> applications = new HashSet<>();
    if (claims != null) {
      for (JsonNode claim : claims) {
        String application = claim.path("applicationName").asText("");
        if (!application.isBlank()) {
          applications.add(application);
        }
      }
    }
    return count
        + (count == 1 ? " service-client claim across " : " service-client claims across ")
        + applications.size()
        + (applications.size() == 1 ? " application" : " applications");
  }

  /** How many removed client ids a summary names before it says there are more. */
  static final int NAMED_CLIENTS = 5;

  /**
   * {@code removed 2 service clients (dev-qits-old, dev-qits-gone); kept 14 (claimed 12, grace 1,
   * caller 1)} — qits-idp's own unclaimed-client sweep. On a dry run it says {@code would remove}.
   *
   * <p>The removed ids are NAMED, at most {@value #NAMED_CLIENTS} of them and then {@code …}: a
   * deleted credential is the one deletion an operator asks about by name, and the full list is in
   * the stored answer beside this line. {@code kept} is the length of qits-idp's own kept list and
   * the three figures its {@code keptCounts} — both read, neither re-added here.
   */
  static String idpServiceClients(JsonNode body) {
    if (body == null) {
      return "no service-client report in the answer";
    }
    JsonNode removed = body.path("removed");
    List<String> named = new ArrayList<>();
    for (JsonNode client : removed) {
      if (named.size() == NAMED_CLIENTS) {
        named.add("…");
        break;
      }
      named.add(client.path("clientId").asText("?"));
    }
    JsonNode counts = body.path("keptCounts");
    return (body.path("dryRun").asBoolean() ? "would remove " : "removed ")
        + removed.size()
        + (removed.size() == 1 ? " service client" : " service clients")
        + (named.isEmpty() ? "" : " (" + String.join(", ", named) + ")")
        + "; kept "
        + body.path("kept").size()
        + " (claimed "
        + counts.path("claimed").asInt()
        + ", grace "
        + counts.path("grace").asInt()
        + ", caller "
        + counts.path("caller").asInt()
        + ")";
  }

  /**
   * {@code 2 image pins — what qits-mirror keeps its mirrored tags by} — qits-maintenance's image
   * pins, a bare array of {@code {name, version}} (ticket qits-2253). Counted, never read further:
   * the rows are qits-mirror's to judge, and they travel to it verbatim.
   */
  static String mirrorImagePins(JsonNode body) {
    int pins = body == null || !body.isArray() ? 0 : body.size();
    return pins
        + (pins == 1 ? " image pin" : " image pins")
        + " — what qits-mirror keeps its mirrored tags by";
  }

  /**
   * {@code deleted 4 cached entries, kept 12 (9 pinned) across 3 cache types; 7 blobs unlinked, 1.2
   * GB reclaimed; tags judged by 31 image pins; 0 errors} — qits-mirror's own sweep report (ticket
   * qits-2253). On a dry run it says {@code would delete} and counts what is {@code condemned}, and
   * the blobs are what is reclaimable rather than what was unlinked.
   *
   * <p><b>Every figure is the mirror's.</b> The per-type figures are summed across its {@code types}
   * rows — a sum of what it reported, not a judgement — and {@code pins.supplied} says whether the
   * tags were judged by pins at all: false is the mirror's fail-safe window rule, which is what a
   * sweep sent without pins gets.
   */
  static String mirrorSweep(JsonNode body) {
    if (body == null) {
      return "no mirror sweep report in the answer";
    }
    boolean dryRun = body.path("dryRun").asBoolean();
    int condemned = 0;
    int deleted = 0;
    int kept = 0;
    int pinned = 0;
    int errors = 0;
    List<String> failed = new ArrayList<>();
    JsonNode types = body.path("types");
    for (JsonNode type : types) {
      condemned += type.path("condemned").asInt();
      deleted += type.path("deleted").asInt();
      kept += type.path("kept").asInt();
      pinned += type.path("pinned").asInt();
      errors += type.path("errors").size();
      if (!text(type, "failure", "").isBlank()) {
        failed.add(type.path("type").asText("?"));
      }
    }
    int removed = dryRun ? condemned : deleted;
    JsonNode blobs = body.path("blobs");
    JsonNode pins = body.path("pins");
    return (dryRun ? "would delete " : "deleted ")
        + removed
        + (removed == 1 ? " cached entry" : " cached entries")
        + ", kept "
        + kept
        + " ("
        + pinned
        + " pinned) across "
        + types.size()
        + (types.size() == 1 ? " cache type; " : " cache types; ")
        + (dryRun
            ? blobs.path("reclaimable").asInt()
                + " blobs reclaimable ("
                + bytes(blobs.path("reclaimableBytes").asLong())
                + ")"
            : blobs.path("unlinked").asInt()
                + " blobs unlinked, "
                + bytes(blobs.path("reclaimedBytes").asLong())
                + " reclaimed")
        + "; "
        + (pins.path("supplied").asBoolean()
            ? "tags judged by " + pins.path("images").asInt() + " image pins"
            : "tags judged by the mirror's own window, no image pins")
        + "; "
        + errors
        + (errors == 1 ? " error" : " errors")
        + (failed.isEmpty() ? "" : "; failed: " + String.join(", ", failed));
  }

  /**
   * {@code filed 1 removal ticket (toggles-smoke qits-123); kept 2; dropped 0; 1 toggle used by a
   * deployed pact; 0 failed} — qits-toggles' retirement report (epic qits-2542, qits-2703), read and
   * never re-judged: which toggle is due, and why one is kept, are qits-toggles' to say. On a dry run
   * it says {@code would file …} and {@code would drop …}.
   */
  static String togglesRetirement(JsonNode body) {
    if (body == null) {
      return "no retirement report in the answer";
    }
    boolean dry = body.path("dryRun").asBoolean();
    JsonNode filed = body.path("filed");
    List<String> named = new ArrayList<>();
    for (JsonNode toggle : filed) {
      if (named.size() == NAMED_CLIENTS) {
        named.add("…");
        break;
      }
      String ticket = toggle.path("ticket").asText("");
      named.add(toggle.path("slug").asText("?") + (ticket.isBlank() ? "" : " " + ticket));
    }
    int used = body.path("used").size();
    return (dry ? "would file " : "filed ")
        + filed.size()
        + (filed.size() == 1 ? " removal ticket" : " removal tickets")
        + (named.isEmpty() ? "" : " (" + String.join(", ", named) + ")")
        + "; kept "
        + body.path("kept").size()
        + "; "
        + (dry ? "would drop " : "dropped ")
        + body.path("dropped").size()
        + "; "
        + used
        + (used == 1 ? " toggle" : " toggles")
        + " used by a deployed pact; "
        + body.path("failed").size()
        + " failed";
  }

  private static String text(JsonNode node, String field, String fallback) {
    JsonNode value = node == null ? null : node.get(field);
    return value == null || value.isNull() ? fallback : value.asText();
  }

  /**
   * Bytes as a person reads them. Powers of 1000 with the SI names, because that is what {@code
   * docker system df} prints and a report that disagreed with the command it summarises would be
   * read as wrong.
   */
  static String bytes(long value) {
    if (value < 1000) {
      return value + " B";
    }
    String[] units = {"kB", "MB", "GB", "TB", "PB"};
    double scaled = value;
    int unit = -1;
    while (scaled >= 1000 && unit < units.length - 1) {
      scaled /= 1000;
      unit++;
    }
    return String.format(Locale.ROOT, "%.1f %s", scaled, units[unit]);
  }
}
