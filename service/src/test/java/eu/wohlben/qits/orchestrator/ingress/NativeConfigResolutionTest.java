package eu.wohlben.qits.orchestrator.ingress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import eu.wohlben.qits.certificates.client.ClientConfig;
import eu.wohlben.qits.certificates.client.PublicCertificateHolder;
import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.ConfigSourceFactory;
import io.smallrye.config.ConfigValue;
import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.time.Duration;
import java.util.Properties;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

/**
 * This service's configuration resolved the way the NATIVE image resolves it under the deployer's
 * variables for {@code tls: wildcard} (qits-3260).
 *
 * <p>The native image has no {@code application.properties} source at 250: Quarkus records the
 * file's values at build time into "Runtime Values", ordinal 0. The JVM build, and so every
 * {@code @QuarkusTest}, reads the file at 250. qits-idp released 2026.1207.134213 with its gate on
 * because of that difference. This test builds the configuration from the parts the native binary
 * has: this service's configuration files (prod) at 0, the deployer's variables as the environment
 * at 300, and the run-time config source factories on the class path. The configuration files are
 * {@code application.properties} and the three modules' {@code
 * META-INF/microprofile-config.properties}, all read at 0: a line in any of them is a build-time
 * value in the native image.
 */
class NativeConfigResolutionTest {

  private static final List<Path> FILES =
      List.of(
          Path.of("src/main/resources/application.properties"),
          Path.of("../orchestrator/src/main/resources/META-INF/microprofile-config.properties"));

  private static final Map<String, String> DEPLOYER =
      Map.of(
          "QITS_TLS_CERT_FILE", "/run/secrets/qits-tls.crt",
          "QITS_TLS_KEY_FILE", "/run/secrets/qits-tls.key",
          "QITS_SERVED_HOSTS", "orchestrator.qits.wohlben.eu",
          "QITS_DOMAIN", "wohlben.eu",
          "QITS_ENVIRONMENT", "dev",
          "QITS_RESOURCE_IDP_CLIENT_ID", "dev-qits-orchestrator",
          "QITS_RESOURCE_IDP_CLIENT_SECRET", "secret");

  /** The keys qits-ingress-core's run-time source sets when the certificate is handed over. */
  private static final List<String> LIBRARY_KEYS =
      List.of(
          "quarkus.http.tls-configuration-name",
          "quarkus.http.ssl-port",
          "qits.ingress.auth.enabled",
          "qits.ingress.cors.enabled",
          "qits.ingress.shutdown.delay",
          "qits.ingress.hosts");

  /** qits-certificates-client's keys (qits-3258); the service relies on their defaults. */
  private static final List<String> CLIENT_KEYS =
      List.of(
          "qits.certificates.client.enabled",
          "qits.certificates.client.url",
          "qits.certificates.client.poll",
          "qits.certificates.client.timeout");

  @Test
  void theNativeImageResolvesWhatTheTestsAssume() throws Exception {
    SmallRyeConfig config = nativeConfig(DEPLOYER);
    assertEquals("qits-wildcard", config.getRawValue("quarkus.http.tls-configuration-name"));
    assertEquals("443", config.getRawValue("quarkus.http.ssl-port"));
    assertEquals("true", config.getRawValue("qits.ingress.auth.enabled"));
    assertEquals("true", config.getRawValue("qits.ingress.cors.enabled"));
    assertEquals("5s", config.getRawValue("qits.ingress.shutdown.delay"));
    assertEquals("orchestrator.qits.wohlben.eu", config.getRawValue("qits.ingress.hosts"));
    // This service's own lines, which nothing at run time competes with.
    assertEquals(
        "/orchestrator/q/swagger-ui,/orchestrator/q/swagger-ui/*,/orchestrator/q/openapi",
        config.getRawValue("qits.ingress.session-paths"));
    assertNull(config.getRawValue("qits.ingress.anonymous-paths"));
    assertNull(config.getRawValue("qits.ingress.docker-realm"));
    assertEquals("true", config.getRawValue("qits.auth.machine.required"));
    assertEquals(
        "https://idp.qits.wohlben.eu/idp",
        config.getValue("quarkus.oidc.auth-server-url", String.class));
  }

  @Test
  void withoutTheCertificateNothingOfDirectIngressIsOn() throws Exception {
    Map<String, String> behindTheEdge = new HashMap<>(DEPLOYER);
    behindTheEdge.remove("QITS_TLS_CERT_FILE");
    behindTheEdge.remove("QITS_TLS_KEY_FILE");
    SmallRyeConfig config = nativeConfig(behindTheEdge);
    for (String key : LIBRARY_KEYS) {
      if (key.equals("quarkus.http.ssl-port")) {
        continue; // Quarkus' own default, 8443, which nothing binds without a TLS configuration.
      }
      assertNull(config.getRawValue(key), key + " is set behind the edge");
    }
  }

  @Test
  void theSettingTurnsAllOfDirectIngressOff() throws Exception {
    Map<String, String> off = new HashMap<>(DEPLOYER);
    off.put("QITS_INGRESS_TLS_ENABLED", "false");
    SmallRyeConfig config = nativeConfig(off);
    assertNull(config.getRawValue("quarkus.http.tls-configuration-name"));
    assertNull(config.getRawValue("qits.ingress.auth.enabled"));
  }

  @Test
  void noConfigurationFileSetsAKeyTheLibrarySets() throws Exception {
    // Such a line holds in the JVM build and silently not in the native image.
    for (Path file : FILES) {
      Map<String, String> values = recorded(file);
      for (String key : CLIENT_KEYS) {
        assertFalse(
            values.containsKey(key),
            key + " is set in " + file + "; the native image would bake it in at build time");
      }
      for (String key : LIBRARY_KEYS) {
        assertFalse(
            values.containsKey(key),
            key + " is set in " + file + "; the native image would not obey it");
      }
      assertFalse(values.containsKey("quarkus.http.cors"), "the library does CORS: " + file);
      assertFalse(
          values.containsKey("quarkus.http.cors.enabled"), "the library does CORS: " + file);
      assertFalse(
          values.containsKey("quarkus.http.proxy.proxy-address-forwarding"),
          "a client could forge X-Forwarded-Host: " + file);
    }
  }

  @Test
  void theCertificateClientResolvesToTheReloadInMemory() throws Exception {
    // qits-certificates-client (qits-3258) ships no config source, only mapping defaults, which
    // rank below "Runtime Values" (0). No configuration file of this service sets one of its keys,
    // so the native image resolves the reload the service intends: the fetch starts with the TLS
    // listener, from qits-certificates by its host name (qits-3607), every 10 minutes.
    SmallRyeConfig config = nativeConfig(DEPLOYER);
    for (String key : CLIENT_KEYS) {
      ConfigValue value = config.getConfigValue(key);
      assertTrue(
          value.getValue() == null || value.getSourceOrdinal() == Integer.MIN_VALUE,
          key + " comes from " + value.getSourceName() + ", not the library's mapping default");
    }
    ClientConfig client = config.getConfigMapping(ClientConfig.class);
    assertEquals(Optional.empty(), client.enabled());
    // No URL is set: the holder dials qits-certificates' one TLS port by its host name under the
    // deployer's QITS_DOMAIN (qits-3607), never the retired <env>-qits-certificates:8443.
    assertEquals(Optional.empty(), client.url());
    assertEquals(
        "https://certificates.qits.wohlben.eu/certificates/api/public-certificate",
        PublicCertificateHolder.defaultUrl(config.getValue("QITS_DOMAIN", String.class)));
    assertEquals(Duration.ofMinutes(10), client.poll());
    assertEquals(Duration.ofSeconds(10), client.timeout());
    // The TLS listener asks qits-ingress-core's TLS configuration, which the library replaces with
    // its per-handshake key store under the same name.
    assertEquals("qits-wildcard", config.getRawValue("quarkus.http.tls-configuration-name"));
  }

  @Test
  void anOperatorSettingStillWinsInTheNativeImage() throws Exception {
    // `qits deployments settings set` reaches the service as an environment variable (300).
    Map<String, String> off = new HashMap<>(DEPLOYER);
    off.put("QITS_CERTIFICATES_CLIENT_ENABLED", "false");
    off.put("QITS_CERTIFICATES_CLIENT_POLL", "1m");
    off.put("QITS_CERTIFICATES_CLIENT_URL", "https://certificates.example.test/a1");
    ClientConfig client = nativeConfig(off).getConfigMapping(ClientConfig.class);
    assertEquals(Optional.of(false), client.enabled());
    assertEquals(Optional.of("https://certificates.example.test/a1"), client.url());
    assertEquals(Duration.ofMinutes(1), client.poll());
  }

  private static SmallRyeConfig nativeConfig(Map<String, String> environment) throws Exception {
    SmallRyeConfigBuilder builder =
        new SmallRyeConfigBuilder()
            .addDefaultInterceptors()
            .withSources(new PropertiesConfigSource(runtimeValues(), "Runtime Values", 0))
            .withSources(new EnvConfigSource(environment, 300))
            // Quarkus' own converter, as both builds have it: "10m" is not an ISO-8601 duration.
            .withConverter(Duration.class, 200, new DurationConverter())
            .withMapping(ClientConfig.class);
    for (ConfigSourceFactory factory : ServiceLoader.load(ConfigSourceFactory.class)) {
      if (factory.getClass().getName().startsWith("eu.wohlben.qits.")) {
        builder.withSources(factory);
      }
    }
    return builder.build();
  }

  /** Every configuration file as the prod build records it, application.properties first. */
  private static Map<String, String> runtimeValues() throws Exception {
    Map<String, String> values = new HashMap<>();
    for (Path file : FILES) {
      recorded(file).forEach(values::putIfAbsent);
    }
    return values;
  }

  /** One file's values for the prod profile. */
  private static Map<String, String> recorded(Path path) throws Exception {
    Properties file = new Properties();
    try (Reader reader = Files.newBufferedReader(path)) {
      file.load(reader);
    }
    Map<String, String> values = new HashMap<>();
    for (String key : file.stringPropertyNames()) {
      if (!key.startsWith("%")) {
        values.putIfAbsent(key, file.getProperty(key));
      }
    }
    for (String key : file.stringPropertyNames()) {
      if (key.startsWith("%prod.")) {
        values.put(key.substring("%prod.".length()), file.getProperty(key));
      }
    }
    return values;
  }
}
