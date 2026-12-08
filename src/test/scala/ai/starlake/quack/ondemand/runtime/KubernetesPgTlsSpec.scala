package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.model.{NodeSpec, PoolKey, Role}
import ai.starlake.quack.ondemand.PgTls
import cats.effect.unsafe.implicits.global
import io.fabric8.kubernetes.api.model.{Pod, Secret}
import io.fabric8.kubernetes.client.server.mock.KubernetesServer
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

class KubernetesPgTlsSpec extends AnyFunSuite with Matchers with BeforeAndAfterEach:
  private val server   = new KubernetesServer(false, true)
  private val nodeKeys = ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
  private val ns       = "default"
  private val spec     = NodeSpec(
    PoolKey("acme", "acme_default", "tls"),
    "quack-pg-tls",
    Role.Dual,
    metastore = Map("pgHost" -> "postgres"),
    s3 = Map.empty
  )

  override def beforeEach(): Unit = server.before()
  override def afterEach(): Unit  = server.after()

  private def backend(
      env: Map[String, String] = Map.empty,
      tls: Option[PgTls] = None,
      podTemplateEnabled: Boolean = false
  ): KubernetesQuackBackend =
    new KubernetesQuackBackend(
      client = server.getClient,
      namespace = ns,
      image = "starlakeai/quack:test",
      quackPort = 8080,
      podLabel = "managed-by=quack-on-demand",
      startupTimeoutSec = 1,
      stopTimeoutSec = 0,
      readPodReady = _ => true,
      readEnv = env.get,
      podTemplateEnabled = podTemplateEnabled,
      nodeKeys = nodeKeys,
      nodeFiles = ai.starlake.quack.NodeFilesConfig(),
      nodeAuthzLimits = ai.starlake.quack.NodeAuthzLimitsConfig(),
      pgTls = tls
    )

  private def pod: Pod = server.getClient.pods.inNamespace(ns).withName(spec.nodeId).get()

  private def tokenSecret: Secret =
    server.getClient.secrets.inNamespace(ns).withName(s"qod-token-${spec.nodeId}").get()

  private def podEnv: Map[String, String] =
    pod.getSpec.getContainers.asScala
      .find(_.getName == "quack")
      .get
      .getEnv
      .asScala
      .map(e => e.getName -> e.getValue)
      .toMap

  private def payload(secret: Secret, key: String): Option[String] =
    Option(secret.getStringData).flatMap(m => Option(m.get(key))).orElse {
      Option(secret.getData).flatMap(m => Option(m.get(key))).map { value =>
        new String(java.util.Base64.getDecoder.decode(value), StandardCharsets.UTF_8)
      }
    }

  private def withBundle[A](contents: String)(run: Path => A): A =
    val file = Files.createTempFile("qod-postgres-ca-", ".pem")
    Files.writeString(file, contents)
    try run(file)
    finally Files.deleteIfExists(file)

  test("QOD TLS aliases ship the CA bytes and point libpq at the persistent pod mount") {
    val pem = "public CA bundle\nsecond certificate\n"
    withBundle(pem) { file =>
      val runtime = backend(
        Map(
          "QOD_PG_SSLMODE"     -> "verify-full",
          "PGSSLMODE"          -> "disable",
          "QOD_PG_SSLROOTCERT" -> file.toString,
          "PGSSLROOTCERT"      -> "/unavailable/lower-priority-ca.pem"
        )
      )
      runtime.start(spec).unsafeRunSync()

      podEnv("PGSSLMODE") shouldBe "verify-full"
      podEnv("PGSSLROOTCERT") shouldBe KubernetesQuackBackend.PgRootCertMountPath
      podEnv.values should not contain file.toString
      podEnv.keySet should not contain "QOD_PG_SSLMODE"
      podEnv.keySet should not contain "QOD_PG_SSLROOTCERT"
      podEnv.keySet should not contain NodeSecretFiles.EphemeralEnv
      payload(tokenSecret, KubernetesQuackBackend.PgRootCertSecretKey) shouldBe Some(pem)

      val volume = pod.getSpec.getVolumes.asScala
        .find(_.getName == KubernetesQuackBackend.SecretsVolumeName)
        .get
      val projection = volume.getProjected.getSources.asScala
        .flatMap(p => Option(p.getSecret))
        .find(_.getName == s"qod-token-${spec.nodeId}")
        .get
      projection.getOptional shouldBe false
      projection.getItems.asScala.map(k => k.getKey -> k.getPath) should contain(
        KubernetesQuackBackend.PgRootCertSecretKey -> KubernetesQuackBackend.PgRootCertSecretKey
      )
      val mount = pod.getSpec.getContainers.asScala
        .find(_.getName == "quack")
        .get
        .getVolumeMounts
        .asScala
        .find(_.getName == KubernetesQuackBackend.SecretsVolumeName)
        .get
      mount.getReadOnly shouldBe true
      mount.getMountPath shouldBe KubernetesQuackBackend.SecretsMountPath

      runtime.stop(spec.poolKey, spec.nodeId).unsafeRunSync()
      tokenSecret shouldBe null
    }
  }

  test("mode-only TLS settings do not project a nonexistent certificate") {
    backend(Map("PGSSLMODE" -> "require")).start(spec).unsafeRunSync()
    podEnv("PGSSLMODE") shouldBe "require"
    podEnv.keySet should not contain "PGSSLROOTCERT"
    payload(tokenSecret, KubernetesQuackBackend.PgRootCertSecretKey) shouldBe None
    pod.getSpec.getVolumes.asScala
      .flatMap(v => Option(v.getProjected).toSeq.flatMap(_.getSources.asScala))
      .flatMap(p => Option(p.getSecret).toSeq.flatMap(_.getItems.asScala))
      .map(_.getKey) should not contain KubernetesQuackBackend.PgRootCertSecretKey
  }

  test("a pod template cannot replace the resolved TLS environment or owned CA volume") {
    withBundle("configured CA\n") { file =>
      val template =
        """apiVersion: v1
          |kind: Pod
          |spec:
          |  containers:
          |  - name: quack
          |    env:
          |    - name: PGSSLROOTCERT
          |      value: /template/ca.pem
          |    volumeMounts:
          |    - name: qod-node-secrets
          |      mountPath: /var/run/qod-secrets
          |      readOnly: false
          |  volumes:
          |  - name: qod-node-secrets
          |    emptyDir: {}
          |""".stripMargin
      backend(
        tls = Some(PgTls(Some("verify-full"), Some(file.toString))),
        podTemplateEnabled = true
      ).start(spec.copy(podTemplateYaml = Some(template))).unsafeRunSync()

      podEnv("PGSSLMODE") shouldBe "verify-full"
      podEnv("PGSSLROOTCERT") shouldBe KubernetesQuackBackend.PgRootCertMountPath
      val volume = pod.getSpec.getVolumes.asScala
        .find(_.getName == KubernetesQuackBackend.SecretsVolumeName)
        .get
      volume.getEmptyDir shouldBe null
      volume.getProjected.getSources.asScala
        .flatMap(p => Option(p.getSecret).toSeq.flatMap(_.getItems.asScala))
        .map(_.getKey) should contain(KubernetesQuackBackend.PgRootCertSecretKey)
      val mount = pod.getSpec.getContainers.asScala
        .find(_.getName == "quack")
        .get
        .getVolumeMounts
        .asScala
        .find(_.getName == KubernetesQuackBackend.SecretsVolumeName)
        .get
      mount.getReadOnly shouldBe true
      mount.getMountPath shouldBe KubernetesQuackBackend.SecretsMountPath
    }
  }

  test(
    "explicit resolved settings override environment aliases, including an empty configuration"
  ) {
    backend(
      env = Map("PGSSLMODE" -> "verify-full", "PGSSLROOTCERT" -> "/manager/only/ca.pem"),
      tls = Some(PgTls())
    ).start(spec).unsafeRunSync()
    podEnv.keySet should not contain "PGSSLMODE"
    podEnv.keySet should not contain "PGSSLROOTCERT"
    payload(tokenSecret, KubernetesQuackBackend.PgRootCertSecretKey) shouldBe None
  }

  test("a missing CA bundle refuses the spawn before creating Kubernetes resources") {
    val missing = Files.createTempFile("qod-missing-ca-", ".pem")
    Files.delete(missing)
    val runtime = backend(tls = Some(PgTls(Some("verify-full"), Some(missing.toString))))
    intercept[java.io.IOException](runtime.start(spec).unsafeRunSync())
    pod shouldBe null
    tokenSecret shouldBe null
    server.getClient.services.inNamespace(ns).withName(spec.nodeId).get() shouldBe null
  }

  test("a failed duplicate start restores the incumbent token and CA bundle") {
    withBundle("original CA\n") { original =>
      withBundle("replacement CA\n") { replacement =>
        val incumbent = backend(tls = Some(PgTls(Some("verify-full"), Some(original.toString))))
        val node      = incumbent.start(spec).unsafeRunSync()
        // Simulate the real API's base64-only read shape (the mock otherwise keeps stringData).
        val secret = tokenSecret
        val values = secret.getStringData.asScala.map { case (key, value) =>
          key -> java.util.Base64.getEncoder.encodeToString(value.getBytes(StandardCharsets.UTF_8))
        }.toMap
        secret.setStringData(null)
        secret.setData(values.asJava)
        server.getClient.secrets.inNamespace(ns).resource(secret).update()

        val racing = backend(tls = Some(PgTls(Some("verify-full"), Some(replacement.toString))))
        intercept[Exception](racing.start(spec).unsafeRunSync())

        pod should not be null
        payload(tokenSecret, KubernetesQuackBackend.TokenSecretKey) shouldBe Some(node.token)
        payload(tokenSecret, KubernetesQuackBackend.PgRootCertSecretKey) shouldBe Some(
          "original CA\n"
        )
      }
    }
  }
