package eu.wohlben.qits.orchestrator.api;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.orchestrator.testdb.EmbeddedPg;
import eu.wohlben.qits.servicemock.idp.MockIdp;
import io.quarkus.test.junit.QuarkusIntegrationTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.http.ContentType;
import io.restassured.specification.RequestSpecification;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Test;

/**
 * The surface of the <em>packaged artifact</em> — the fast-jar under {@code ./mvnw verify
 * -DskipITs=false}, the GraalVM binary under {@code -Dnative} — because that is where a whole class
 * of failure is visible and nowhere else.
 *
 * <p>Every other test here is a {@code @QuarkusTest}: it augments and runs in the build JVM, with
 * the full classpath present, reflection unrestricted, its datasource keys handed to it by a config
 * source and its peers replaced by an {@code @Alternative}. A native image has none of those. What
 * this asserts is exactly what that difference can lose:
 *
 * <ul>
 *   <li>the build-time route prefixes — {@code /orchestrator/api} and {@code /orchestrator/q} —
 *       which the edge path-routes verbatim on every host and no unprefixed form falls back to;
 *   <li>the shipped datasource <b>expression</b>: the launched process is handed {@code
 *       QITS_RESOURCE_DB_*}, the generic contract a deployment supplies, rather than the datasource
 *       keys, so the jar's own {@code ${…}} indirection is what is under test;
 *   <li>Flyway's migration surviving as a classpath resource, proven by reading a written row back
 *       over JDBC rather than through the API that wrote it;
 *   <li>every response type reaching Jackson through {@code Response.entity(...)}, which the
 *       build-time analysis cannot see — that is what {@link ApiWireReflection} is for, and a
 *       missing entry there is a 500 in the binary while the JVM suite stays green. The 202 from a
 *       started run is exactly such a response.
 * </ul>
 *
 * <p><b>This is also a place the identity contract is real.</b> A {@code @QuarkusTest} names its
 * caller with {@code @TestSecurity}; the launched artifact runs as a deployment does, so the roles
 * have to arrive in a bearer the shipped OIDC tenant validates — here one {@link MockIdp} minted
 * ({@link PackagedWithIdp}). A request without one is asserted to be refused. Forward-auth's {@code
 * X-Qits-User} / {@code X-Qits-Roles} leave qits-auth-core with qits-1338 (epic qits-543).
 *
 * <p><b>And the peers here are REAL calls to a port nothing listens on.</b> The profile points every
 * target at a dead loopback address, so the run this launches fails every step in milliseconds —
 * which is the honest end-to-end proof that the executor, the store and the API carry a failure all
 * the way to a readable row without any of the suite's fakes involved.
 *
 * <p>ITs are skipped by default ({@code skipITs} in the root pom) because they need a {@code
 * package} to have happened. Ask for them explicitly.
 */
@QuarkusIntegrationTest
@TestProfile(PackagedSurfaceIT.PackagedWithIdp.class)
public class PackagedSurfaceIT {

  /** The database this IT hands the launched process, on a name of its own. */
  private static final String DATABASE = "orchestrator_packaged_it";

  /**
   * The event bus's outbox, on a name of its own — and NOT overridden by the story profile below,
   * unlike the run log. Nothing writes to it in either suite (the bus is dark in both), so one
   * database serves them; what must not be shared is the run log, which both suites assert against.
   */
  private static final String EVENTSTREAM_DATABASE = "orchestrator_it_eventstream";

  /**
   * Hands the launched artifact a database the way a deployment does — as the generic resource
   * triple, not as the datasource keys — and points every peer at a port nothing listens on.
   *
   * <p>The url travels through a system property rather than a static field: a test profile is
   * instantiated in more than one classloader, so a field written by one copy is not the field the
   * other reads, while the process has exactly one property table.
   */
  public static class PackagedUnderTarget implements QuarkusTestProfile {

    private static final String URL_PROPERTY = "qits.test.packaged-surface-it.db-url";

    private static final String EVENTSTREAM_URL_PROPERTY =
        "qits.test.packaged-surface-it.eventstream-db-url";

    @Override
    public Map<String, String> getConfigOverrides() {
      String dead = "http://127.0.0.1:" + deadPort();
      // A mutable map rather than Map.of: EVERY peer belongs on the dead port, and there are more
      // of them than that factory takes pairs. A peer missing from this list would be left on its
      // shipped alias, so "every peer fails" would be true only by accident of that name not
      // resolving in the step container.
      Map<String, String> overrides = new java.util.LinkedHashMap<>();
      overrides.put("QITS_RESOURCE_DB_URL", databaseUrl(URL_PROPERTY, DATABASE));
      overrides.put("QITS_RESOURCE_DB_USERNAME", EmbeddedPg.USER);
      overrides.put("QITS_RESOURCE_DB_PASSWORD", EmbeddedPg.PASSWORD);
      // The qits-eventstream jar's outbox. A launched process runs in NORMAL mode, so the %test
      // darkening in application.properties does not reach it and the datasource is opened and
      // migrated exactly as a deployment's is — which is the point: a process handed no eventstream
      // url dies at Flyway naming the missing variable, and that is the second half of the resource
      // contract .config/qits/deployments.yml declares.
      overrides.put(
          "QITS_RESOURCE_EVENTSTREAM_URL",
          databaseUrl(EVENTSTREAM_URL_PROPERTY, EVENTSTREAM_DATABASE));
      overrides.put("QITS_RESOURCE_EVENTSTREAM_USERNAME", EmbeddedPg.USER);
      overrides.put("QITS_RESOURCE_EVENTSTREAM_PASSWORD", EmbeddedPg.PASSWORD);
      // …and the bus itself stays dark, for the same reason every peer is on a dead port: there is
      // no qits-events here, and enabled the subscriber would redial a stream nobody serves for the
      // whole of the suite. It is a runtime key, so a launched process takes it.
      overrides.put("qits.eventstream.enabled", "false");
      // The platform domain every edge address expands (qits-1423). A launched process runs in
      // NORMAL mode, where the shipped lines carry no default for QITS_DOMAIN and a process without
      // it refuses to start; `.invalid` is reserved and resolves nowhere, so the one address left
      // un-overridden below — the tenant's idp — fails exactly as the old wire alias did.
      overrides.put("QITS_DOMAIN", "orchestrator-it.invalid");
      overrides.put("qits.orchestrator.targets.artifacts-url", dead);
      overrides.put("qits.orchestrator.targets.containers-url", dead);
      overrides.put("qits.orchestrator.targets.deployments-url", dead);
      // projects and workspaces are the merged-branch sweep's two peers (2026-08-25); the
      // catalogue moved from projects to the githost (qits-3387).
      overrides.put("qits.orchestrator.targets.projects-url", dead);
      overrides.put("qits.orchestrator.targets.githost-url", dead);
      overrides.put("qits.orchestrator.targets.workspaces-url", dead);
      // maintenance is the pin source the registry keeps against for what repositories' mains
      // reference (2026-09-04).
      overrides.put("qits.orchestrator.targets.maintenance-url", dead);
      // idp is the service-client sweep's peer (qits-878).
      overrides.put("qits.orchestrator.targets.idp-url", dead);
      // mirror is the mirror sweep's peer (qits-2253).
      overrides.put("qits.orchestrator.targets.mirror-url", dead);
      // toggles is the retirement run's peer (qits-2703).
      overrides.put("qits.orchestrator.targets.toggles-url", dead);
      // The clock must not start a run beside the one this IT starts itself.
      overrides.put("quarkus.scheduler.enabled", "false");
      return overrides;
    }

    /**
     * The parking trick itself, {@code protected} and parameterised so a subclass in another
     * package can reuse it rather than copy it.
     *
     * <p>{@code stories.support.StoryProfile} needs a database of its OWN — the story catalogue
     * starts four gc runs and reads the history back, and sharing a database with this IT would
     * make each suite's assertions depend on whether the other had run. What it must not have of
     * its own is a second copy of the two-classloader workaround, which is the thing that is easy
     * to get subtly wrong; so the name is the subclass's and the mechanism stays here.
     */
    protected static synchronized String databaseUrl(String property, String database) {
      String recorded = System.getProperty(property);
      if (recorded != null) {
        return recorded;
      }
      // localhost resolves for the launched process too — it is a child of this JVM on this host.
      String url = EmbeddedPg.url(database);
      System.setProperty(property, url);
      return url;
    }

    /** A port taken and released, so a connection to it is refused rather than hanging. */
    private static int deadPort() {
      try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
        return socket.getLocalPort();
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /**
   * {@link PackagedUnderTarget} with the shipped OIDC tenant pointed at a {@link MockIdp} rather than
   * at the unreachable derived idp alias, so an operator's bearer is validated the way a deployment
   * validates it. Everything else is the parent's; {@code StoryProfile} is where the gate's
   * refusals are under test.
   */
  public static class PackagedWithIdp extends PackagedUnderTarget {

    @Override
    public Map<String, String> getConfigOverrides() {
      MockIdp idp = MockIdp.ensureStarted();
      Map<String, String> overrides = new java.util.LinkedHashMap<>(super.getConfigOverrides());
      overrides.put("quarkus.oidc.auth-server-url", idp.baseUrl());
      return overrides;
    }
  }

  /** An authenticated operator: a bearer from this run's idp, {@code qits:admin} in its groups. */
  private static RequestSpecification asAdmin() {
    return given().header("Authorization", "Bearer " + adminToken());
  }

  private static String adminToken() {
    return MockIdp.attach()
        .token()
        .subject("packaged-it")
        .audience("qits-platform")
        .groups("qits:admin")
        .mint();
  }

  @Test
  public void aRunStartsAsA202AndItsFailureIsCarriedAllTheWayIntoAReadableRow() {
    String id =
        asAdmin()
            .contentType(ContentType.JSON)
            .body("{\"dryRun\":false}")
            .when()
            .post("/orchestrator/api/processes/gc/runs")
            .then()
            // The 202 body goes out through Response.entity(...), which the native analysis cannot
            // see: a missing ApiWireReflection entry is a 500 here and green everywhere else.
            .statusCode(202)
            .contentType(ContentType.JSON)
            .body("id", Matchers.notNullValue())
            .extract()
            .path("id");

    String status = awaitClosed(id);
    // Every peer is a dead port, so every step that calls one fails; the run is FAILED and the
    // reason is a sentence rather than a stack trace.
    org.junit.jupiter.api.Assertions.assertEquals("FAILED", status);

    asAdmin()
        .when()
        .get("/orchestrator/api/runs/" + id)
        .then()
        .statusCode(200)
        // The whole gc plan, one row per StepDefinition in GcProcess.steps() — twenty-one since
        // pins.ci left with qits-ci (qits-3874), the same count ProcessApiTest and the userflow IT pin.
        // Step 0 is the first peer read and fails; step 7 (the registry plan) depends on all four
        // pin reads and is skipped fail-closed when they do. The qits oidc client is shipped off
        // and this profile leaves it so, so PeerClient fails closed before dialling (epic qits-543:
        // no bearer, no call) — the dead port is never reached, and the error says so.
        .body("steps.size()", Matchers.equalTo(21))
        .body("steps[0].status", Matchers.equalTo("FAILED"))
        .body("steps[0].error", Matchers.containsString("was not called"))
        .body("steps[7].status", Matchers.equalTo("SKIPPED"))
        .body("steps[7].error", Matchers.containsString("skipped:"));

    // The round trip above would look identical against any database at all, so read the rows back
    // out of the postgres this JVM handed the process through ${QITS_RESOURCE_DB_URL}. That is the
    // whole claim: the shipped expression resolved, and Flyway's migration survived as a classpath
    // resource — exactly the shape a native image drops.
    assertTrue(stepRows(id) == 21, "the packaged process must have written its steps");
  }

  @Test
  public void thereIsNoAnonymousSurface() {
    given().when().get("/orchestrator/api/processes").then().statusCode(401);
  }

  @Test
  public void theMachineRoutesAreUnderTheSegmentAndAMistypedOneAnswersNoData() {
    asAdmin().when().get("/orchestrator/api/processes").then().statusCode(200);

    // The edge path-routes verbatim, so there is no unprefixed form to fall back to.
    asAdmin().when().get("/api/processes").then().statusCode(404);

    String body =
        asAdmin().when().get("/orchestrator/api/nope").then().statusCode(404).extract().asString();
    assertFalse(body.contains("\"steps\""), "a mistyped path must not answer with data: " + body);
  }

  /** A path that matches no route answers 404, so a JSON parser never gets a page. */
  @Test
  public void aMistypedMachinePathIs404AndNeverThePage() {
    asAdmin()
        .when()
        .get("/orchestrator/api/nope")
        .then()
        .statusCode(404);

    given()
        .when()
        .get("/orchestrator/q/nope")
        .then()
        .statusCode(404);
  }

  /** THE BARE SEGMENT IS A MACHINE PATH AND ANSWERS LIKE ONE: it belongs to no route, so 404. */
  @Test
  public void theBareSegmentIsAMachinePathAndIsA404NeverThePage() {
    given()
        .when()
        .get("/orchestrator")
        .then()
        .statusCode(404);

    // The old client address, which nothing serves any more.
    given()
        .when()
        .get("/orchestrator/")
        .then()
        .statusCode(404);
  }

  @Test
  public void theReadinessEndpointIsWhereTheDeploymentLooksForIt() {
    given()
        .when()
        .get("/orchestrator/q/health/ready")
        .then()
        .statusCode(200)
        .body("status", Matchers.equalTo("UP"));
  }

  @Test
  public void theApiDocumentAndItsUiAreServedUnderTheSegment() {
    // Both live under quarkus.http.non-application-root-path, which sits OUTSIDE quarkus.rest.path
    // and carries /orchestrator on its own; at / they would be unreachable through qits-gateway.
    given().when().get("/orchestrator/q/openapi").then().statusCode(200);
    given().when().get("/orchestrator/q/swagger-ui/").then().statusCode(200);
  }

  private static String awaitClosed(String id) {
    Instant deadline = Instant.now().plus(Duration.ofSeconds(60));
    while (Instant.now().isBefore(deadline)) {
      String status =
          asAdmin()
              .when()
              .get("/orchestrator/api/runs/" + id)
              .then()
              .statusCode(200)
              .extract()
              .path("status");
      if (!"RUNNING".equals(status)) {
        return status;
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new AssertionError("run " + id + " never finished");
  }

  private static int stepRows(String runId) {
    String url = EmbeddedPg.url(DATABASE);
    try (Connection connection =
            DriverManager.getConnection(url, EmbeddedPg.USER, EmbeddedPg.PASSWORD);
        PreparedStatement query =
            connection.prepareStatement("select count(*) from op_step where run_id = ?::uuid")) {
      query.setString(1, runId);
      try (ResultSet found = query.executeQuery()) {
        found.next();
        return found.getInt(1);
      }
    } catch (Exception e) {
      throw new IllegalStateException("could not read the resource database back", e);
    }
  }
}
