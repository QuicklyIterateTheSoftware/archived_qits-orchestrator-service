package eu.wohlben.qits.orchestrator.peer;

/**
 * The ten peers, by their wire name.
 *
 * <p>qits-ci was the eleventh, read for the CI daemon pin; it was retired by qits-3382 and its
 * target went with the {@code pins.ci} step (qits-3874).
 *
 * <p>Constants rather than an enum because the same string is two things at once: the value a step
 * reports as its {@code target}, and the middle of the config key {@code
 * qits.orchestrator.targets.<name>-url}. An enum would have to spell the mapping out twice; a
 * string spells it once.
 *
 * <p>Before the epic qits-540 dossier's 'Plan (as of 2026-09-13)', C4, this string was also the
 * name of a dedicated oidc client — one per peer, because a token was cut FOR one service. {@code
 * PeerTokens} now mints from one named client, {@code qits}, for every peer alike.
 */
public final class PeerTarget {

  /** qits-artifacts — the registry's own GC engine, plan and sweep. */
  public static final String ARTIFACTS = "artifacts";

  /** qits-containers — the platform's docker socket: images, volumes and buildkit cache. */
  public static final String CONTAINERS = "containers";

  /** qits-platform-deployments — the image shas a restart or a rollback would pull. */
  public static final String DEPLOYMENTS = "deployments";

  /** qits-projects — the project launch pins. */
  public static final String PROJECTS = "projects";

  /**
   * qits-githost-goservice — the repository catalogue the branch sweep runs over, since the githost
   * owns the repository rows (qits-3387), and the tag sweep (qits-3841).
   */
  public static final String GITHOST = "githost";

  /** qits-workspaces — branch semantics and the merged-branch sweep. */
  public static final String WORKSPACES = "workspaces";

  /** qits-platform-maintenance — the dependency pins every repository's main still references. */
  public static final String MAINTENANCE = "maintenance";

  /**
   * qits-idp — the service-client store, swept against the idp-client claims qits-deployments
   * holds (ticket qits-878). The same {@code qits} bearer as every other peer: qits-idp mints
   * {@code qits-platform} on every token, so no second client and no second audience.
   */
  public static final String IDP = "idp";

  /**
   * qits-mirror — the pull-through caches, whose mirrored image tags are evicted by the image pins
   * qits-maintenance reads off every repository's manifests (ticket qits-2253). Its own cron is
   * gone: the gc run's {@code mirror.sweep} is the only clock its eviction has.
   */
  public static final String MIRROR = "mirror";

  /**
   * qits-toggles — the feature toggles, whose retirement run files a removal ticket for every
   * toggle no deployed consumer's pact has used for three days (epic qits-2542, qits-2703). The gc
   * run's {@code toggles.retirement} is that run's only clock. It deletes nothing itself: the ticket
   * asks a person to delete a declaration.
   */
  public static final String TOGGLES = "toggles";

  private PeerTarget() {}
}
