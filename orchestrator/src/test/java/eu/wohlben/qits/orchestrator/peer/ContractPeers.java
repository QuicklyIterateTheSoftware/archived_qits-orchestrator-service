package eu.wohlben.qits.orchestrator.peer;

import eu.wohlben.qits.http.QitsHttpClients;
import io.opentelemetry.api.OpenTelemetry;
import java.time.Duration;
import java.util.Optional;

/**
 * Peer clients outside CDI for the gc process's consumer pacts (ticket qits-1149): the real {@link
 * PeerClient} against a pact mock server, and a {@link FakePeers} whose every peer has a url of its
 * own, so a recorded call says which peer it went to.
 */
public final class ContractPeers {

  private ContractPeers() {}

  /**
   * The real client with every peer at {@code baseUrl}, and a stand-in bearer: {@link PeerClient}
   * refuses to send any call with no bearer at all (qits-543), and the mock checks the rest of the
   * request regardless of what the bearer says.
   */
  public static PeerClient against(String baseUrl) {
    return against(baseUrl, Optional.of("a-contract-test-bearer"));
  }

  /**
   * The real client with every peer at {@code baseUrl}, {@link PeerTokens} handing it {@code
   * bearer} where there is one: the token a provider state's {@code Authorization} carries.
   */
  public static PeerClient against(String baseUrl, Optional<String> bearer) {
    PeerClient client = wire(new PeerClient(), target -> baseUrl);
    client.clients = QitsHttpClients.of(OpenTelemetry.noop(), null);
    client.tokens =
        new PeerTokens() {
          @Override
          public Optional<String> token(String target) {
            return bearer;
          }
        };
    return client;
  }

  /**
   * A fake whose peer {@code <target>} sits at {@code http://<target>}, so {@link #target} reads
   * the peer back off a recorded call's url.
   */
  public static FakePeers fake() {
    return fake(new FakePeers());
  }

  /** {@link #fake()} for a subclass a test brings, wired the same way. */
  public static <T extends FakePeers> T fake(T fake) {
    return wire(fake, target -> "http://" + target);
  }

  /**
   * A {@link #fake()} for every peer but {@code target}, whose calls go to {@code real} instead:
   * the artifacts cleanup rows (ticket qits-2138) read the five pins from scripted answers and send
   * the one call the row is about to the pact mock server.
   */
  public static FakePeers fakeExcept(String target, PeerClient real) {
    return wire(
        new FakePeers() {
          @Override
          public PeerExchange get(String peer, String path) {
            return peer.equals(target) ? real.get(peer, path) : super.get(peer, path);
          }

          @Override
          public PeerExchange post(String peer, String path, String body) {
            return peer.equals(target) ? real.post(peer, path, body) : super.post(peer, path, body);
          }
        },
        peer -> "http://" + peer);
  }

  /** The peer a {@link #fake()} call went to: the host of its url. */
  public static String target(PeerCall call) {
    String rest = call.url().substring("http://".length());
    return rest.substring(0, rest.indexOf('/'));
  }

  /** The path of a {@link #fake()} call, without its peer. */
  public static String path(PeerCall call) {
    String rest = call.url().substring("http://".length());
    return rest.substring(rest.indexOf('/'));
  }

  private static <T extends PeerClient> T wire(
      T client, java.util.function.Function<String, String> url) {
    client.artifactsUrl = url.apply(PeerTarget.ARTIFACTS);
    client.containersUrl = url.apply(PeerTarget.CONTAINERS);
    client.deploymentsUrl = url.apply(PeerTarget.DEPLOYMENTS);
    client.projectsUrl = url.apply(PeerTarget.PROJECTS);
    client.githostUrl = url.apply(PeerTarget.GITHOST);
    client.workspacesUrl = url.apply(PeerTarget.WORKSPACES);
    client.maintenanceUrl = url.apply(PeerTarget.MAINTENANCE);
    client.idpUrl = url.apply(PeerTarget.IDP);
    client.mirrorUrl = url.apply(PeerTarget.MIRROR);
    client.togglesUrl = url.apply(PeerTarget.TOGGLES);
    client.callTimeout = Duration.ofSeconds(10);
    client.tokens =
        new PeerTokens() {
          @Override
          public Optional<String> token(String target) {
            return Optional.empty();
          }
        };
    return client;
  }
}
