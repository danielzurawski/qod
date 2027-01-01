package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.model.{NodeSpec, PoolKey, Role, RunningNode}
import ai.starlake.quack.ondemand.PgTls
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import io.fabric8.kubernetes.api.model._
import io.fabric8.kubernetes.client.KubernetesClient
import io.fabric8.kubernetes.client.utils.Serialization

import java.nio.file.{Files, Paths}
import java.time.Instant
import scala.jdk.CollectionConverters._

/** Kubernetes-backed quack node runtime.
  *
  * Creates one Pod + one Service per node. Labels carry pool key, role and `maxConcurrent` so an
  * orphan-discovery pass can reconstruct [[ai.starlake.quack.model.RunningNode]] after a manager
  * restart.
  *
  * Four Secrets accompany each pod, all delivered as FILES of one read-only projected volume
  * (`qod-node-secrets`, mode 0400, mounted at [[KubernetesQuackBackend.SecretsMountPath]] and named
  * by `QOD_SECRETS_DIR`), never as env vars: a node user with SQL can read its own process
  * environment back.
  *   - per-pool `qod-fedsql--${tenant}--${tenantDb}--${pool}` holds the pool's init SQL: the
  *     resolved federation SQL (`spec.extraSetupSql`) and the tenant-db's and the pool's own
  *     initSql (`spec.tenantDbInitSql`, `spec.tenantPoolInitSql`), each key only when non-empty,
  *     the Secret only when one is; all pods of the pool share it. Each initSql sits under the key
  *     its trust names ([[NodeSecretFiles.tenantInitFiles]]), and a pod projects only the keys its
  *     own spec holds, so a pod started for a trusted text never reads a later untrusted one as
  *     trusted.
  *   - per-pool `qod-nodeenv--${tenant}--${tenantDb}--${pool}` holds the sensitive metastore values
  *     ([[ai.starlake.quack.model.TenantDb.NodeSecretEnvKeys]]: `pgPassword`, `encryptionKey`,
  *     taken from the metastore by [[NodeMetastore.secrets]]) plus the manager's own object-store
  *     credentials ([[NodeSecretFiles.CloudCredKeys]]); all pods of the pool share it, since they
  *     all attach the same tenant-db with the same credentials.
  *   - per-pod `qod-token-${nodeId}` holds the bearer token the manager uses to call this specific
  *     pod's `/quack` endpoint. The token survives manager restart -- [[discoverExisting]] reads it
  *     back from the Secret to repopulate the in-memory cache, so adopted pods stop 401-ing after a
  *     restart. It also holds the node's key ([[KubernetesQuackBackend.AuthzKeySecretKey]]), which
  *     the manager derives from its node-key secret and the node id, so every start writes the same
  *     one, and the configured Postgres CA bundle. The bundle stays projected throughout the pod's
  *     lifetime, so later libpq connections can read it too.
  *   - per-pod `qod-store-${nodeId}` holds the scoped per-database object-store `CREATE SECRET` SQL
  *     (authored by `ObjectStoreSecret.sql`, [[ai.starlake.quack.model.NodeSpec.objectStoreSql]])
  *     when non-empty; only that one node's pod references it.
  *
  * The per-pool names end `--p<protocol>`, the manager's node protocol, so two releases sharing the
  * namespace write their own. A pod an earlier release started reads its per-pool Secrets under the
  * names of that release, unversioned (the oldest with `-` between the names), until the manager
  * next starts it (a container restart is not that): those stay until no pod reads them
  * ([[collectUnread]]).
  *
  * UPGRADE NOTE: pods created by an earlier manager still carry the old shape (`secretKeyRef` env
  * vars, or plain env before that) and are NOT healed in place: restart every node after upgrading.
  * The node image's entrypoint no longer passes a token argument, so old pod specs need the
  * matching old image.
  */
final class KubernetesQuackBackend(
    client: KubernetesClient,
    namespace: String,
    image: String,
    quackPort: Int,
    podLabel: String,
    startupTimeoutSec: Int,
    readPodReady: Pod => Boolean = pod => Option(pod.getStatus).map(_.getPhase).contains("Running"),
    readEnv: String => Option[String] = name => Option(System.getenv(name)),
    podTemplateEnabled: Boolean = false,
    // k8s.serviceAccount / k8s.serviceType (QOD_K8S_SERVICE_ACCOUNT / QOD_K8S_SERVICE_TYPE).
    serviceAccount: Option[String] = None,
    serviceType: String = "ClusterIP",
    // Pod-level runAsUser/fsGroup for the default security posture (see buildPod). A pod template's
    // own securityContext.runAsUser (if set) wins over this default.
    runAsUser: Long = 1000L,
    // k8s.azureWorkloadIdentity (QOD_K8S_AZURE_WORKLOAD_IDENTITY): label the pods whose database
    // signs through the credential chain (signsThroughChain) for the AKS workload identity
    // webhook, which mounts the service account's federated token and sets AZURE_* for the azure
    // extension (AzureCredentialChain).
    azureWorkloadIdentity: Boolean = false,
    // Bound on stop()'s wait for the pod object to actually disappear (and on start()'s
    // poll for a Terminating twin to clear before retrying a 409'd create).
    stopTimeoutSec: Int = 60,
    // The keys every pod's QOD_NODE_AUTHZ_KEY file derives from (Main passes the manager's, so its
    // session handles verify). Required: keys of another secret would have pods refuse every handle.
    nodeKeys: ai.starlake.quack.edge.authz.NodeKeys,
    // The extension policy every pod's qod-node fixes before its database opens (spec decision 17).
    nodeExtensions: ai.starlake.quack.NodeExtensionsConfig =
      ai.starlake.quack.NodeExtensionsConfig(),
    // Whether every pod's node may open local files. Required: a default would leave a pod's local
    // files on whatever the manager was told.
    nodeFiles: ai.starlake.quack.NodeFilesConfig,
    // The decide limits every pod's qod-node reads at start. Required (Main passes the manager's): a
    // default would silently run qod-node's own limits.
    nodeAuthzLimits: ai.starlake.quack.NodeAuthzLimitsConfig,
    // None retains the injectable environment used by embedders and tests; production passes the
    // same resolved settings that its JDBC connections and local nodes use.
    pgTls: Option[PgTls] = None,
    // The manager's node protocol (production passes it: managers of two releases can share a
    // namespace). It names the per-pool Secrets and labels them and the pods.
    nodeOwner: Option[Int] = None
) extends QuackBackend,
      LazyLogging:

  private val (labelKey, labelValue) =
    podLabel.split("=", 2) match
      case Array(k, v) => (k, v)
      case _           => sys.error(s"invalid podLabel: $podLabel")

  private val tokens = scala.collection.concurrent.TrieMap.empty[String, String]

  /** The nodes of a pool start at once, and each start writes the pool's Secrets. A write over an
    * existing Secret reads its version and puts it back once, and the API server refuses the put of
    * a version another write replaced meanwhile, so writes of one name take turns here. Several
    * names share a lock, which only makes their writes take turns too.
    */
  private val secretWriteLocks = Array.fill(64)(new Object)

  private def writeSecret(secret: Secret): Unit =
    val name = secret.getMetadata.getName
    secretWriteLocks(Math.floorMod(name.hashCode, secretWriteLocks.length)).synchronized {
      client.secrets.inNamespace(namespace).resource(secret).createOr(r => r.update())
    }
    ()

  private val postgresEnv = pgTls.getOrElse(PgTls.fromEnv(readEnv)).nodeEnv

  // Metastore keys that reach no pod, named once per pool and key.
  private val droppedKeys = new NodeMetastore.DroppedKeys(logger)

  override val allowsLocalFiles: Boolean = nodeFiles.allowLocal

  override val supportsPlacement: Boolean = true

  /** The labels naming a pool, as written on a pod or a per-pool Secret and selected on: one place,
    * so a selector always reads what was written. [[discoverExisting]] reads them back.
    */
  private def poolLabels(key: PoolKey): java.util.Map[String, String] =
    val m = new java.util.HashMap[String, String]()
    m.put("quack-tenant", PoolLabelValue.encode(key.tenant))
    m.put("quack-tenant-db", PoolLabelValue.encode(key.tenantDb))
    m.put("quack-pool", PoolLabelValue.encode(key.pool))
    m

  private def buildLabels(spec: NodeSpec): java.util.Map[String, String] =
    val m = new java.util.HashMap[String, String]()
    m.put(labelKey, labelValue)
    m.putAll(poolLabels(spec.poolKey))
    m.put("quack-role", spec.role.toString)
    m.put("quack-max-concurrent", spec.maxConcurrent.toString)
    // Per-node identity. Without this, the per-node Service's selector
    // (managed-by + tenant + pool) matches every pod in the pool, so the
    // K8s endpoints for `quack-<pool>-1` end up pointing at all N pods.
    // Manager calls then round-robin across pods with mismatching auth
    // tokens, producing intermittent "Authentication failed".
    m.put("quack-node-id", spec.nodeId)
    nodeOwner.foreach(p => m.put(KubernetesQuackBackend.NodeProtocolLabel, p.toString))
    if signsThroughChain(spec) then m.put(KubernetesQuackBackend.AzureWorkloadIdentityLabel, "true")
    m

  /** Whether `spec`'s node signs its data path with the instance's identity, so needs the workload
    * identity webhook's token: the flag is on, its database's path is on Azure, it holds no keys of
    * its own and the manager no connection string, and the chain is on. The spawn scripts decide
    * the same way whether to create the chain secret. Branch, maintenance and merge nodes carry
    * their database's path and keys, so they follow it. Any other pod gets no Azure identity and
    * does not depend on the webhook.
    */
  private def signsThroughChain(spec: NodeSpec): Boolean =
    azureWorkloadIdentity &&
      AzureCredentialChain.isAzurePath(spec.metastore.getOrElse("dataPath", "")) &&
      spec.objectStoreSql.isEmpty &&
      !readEnv(AzureCredentialChain.ConnectionStringEnv).exists(_.nonEmpty) &&
      AzureCredentialChain.enabled(
        readEnv(AzureCredentialChain.ChainEnv),
        readEnv(AzureCredentialChain.AccountEnv)
      )

  private def buildPod(spec: NodeSpec, token: String): Pod =
    val envs = new java.util.ArrayList[EnvVar]()
    // spec.metastore is ALREADY the fully-resolved, per-kind node metastore --
    // PoolSupervisor.effectiveMetastoreFor merged the manager defaults with the
    // tenant-db's own params and dropped whatever the kind doesn't want (e.g. no
    // `dataPath` for a pathless duckdb-file / in-memory tenant-db). Do NOT overlay
    // a separate defaults map here: re-merging manager defaults on top of this
    // would resurrect a key `effectiveMetastoreFor` deliberately removed (e.g. the
    // bootstrap tenant-db's DuckLake directory reappearing as `dataPath` on a
    // pathless duckdb-file node, which then fails ATTACH with "Is a directory").
    // Sensitive values never become EnvVars at all, neither plain (a pod spec is readable by anyone
    // with `kubectl get pod -o yaml`) nor `secretKeyRef` (a node user with SQL reads its own
    // process environment back through getenv() or /proc/self/environ). Every
    // NodeSecretFiles.Keys value (pgPassword, encryptionKey, federation SQL, object-store SQL, the
    // token, the forwarded QOD_S3_* / QOD_AZURE_* credentials) reaches the spawn script as a file of
    // the read-only `qod-node-secrets` projected volume instead (secretsVolume below), whose
    // Secrets start() creates before the pod.
    // Only TenantDb.NodeEnvKeys of the metastore become env (NodeMetastore): the metastore is
    // tenant-admin input, and any other name (BASH_ENV, PATH, LD_PRELOAD, QOD_NODE_BIN...) would run
    // commands in the pod before the node starts, or give the pod a second value of a variable set
    // below (its id, kind...).
    droppedKeys.report(spec.poolKey, spec.metastore)
    NodeMetastore.env(spec.metastore).foreach { case (k, v) =>
      val e = new EnvVar()
      e.setName(k)
      e.setValue(v)
      envs.add(e)
    }
    // Mirror the env-inheritance LocalQuackBackend gets for free (via ProcessBuilder): forward the
    // non-secret object-store settings present on the manager process so spawn-quack-node.sh can
    // build CREATE SECRET for s3:// / az:// / gs:// data paths (the credentials themselves ride
    // the node-env Secret, see nodeEnvSecretValues). The manager's own: no metastore key replaces
    // or suppresses one.
    KubernetesQuackBackend.cloudCredEnvVars.filterNot(NodeSecretFiles.isKey).foreach { name =>
      readEnv(name).foreach { v =>
        val e = new EnvVar()
        e.setName(name)
        e.setValue(v)
        envs.add(e)
      }
    }
    // The manager's path is meaningless in a pod. The bundle travels in the node's Secret and
    // remains mounted for every libpq connection throughout the pod's lifetime.
    postgresEnv.toList.sorted.foreach { case (name, value) =>
      val e = new EnvVar()
      e.setName(name)
      e.setValue(
        if name == "PGSSLROOTCERT" then KubernetesQuackBackend.PgRootCertMountPath else value
      )
      envs.add(e)
    }
    // Pass the tenant-db kind so spawn-quack-node.sh selects the right
    // catalog attach path (ducklake / duckdb-file / in-memory).
    val kindEnv = new EnvVar()
    kindEnv.setName("kind")
    kindEnv.setValue(spec.kindWire)
    envs.add(kindEnv)
    val secretsDirEnv = new EnvVar()
    secretsDirEnv.setName(NodeSecretFiles.DirEnv)
    secretsDirEnv.setValue(KubernetesQuackBackend.SecretsMountPath)
    envs.add(secretsDirEnv)
    val portEnv = new EnvVar()
    portEnv.setName("QOD_NODE_PORT")
    portEnv.setValue(quackPort.toString)
    envs.add(portEnv)
    // The node image's qod-node (CI's Linux build) serves the distributed engine's exchange.
    val exchangeEnv = new EnvVar()
    exchangeEnv.setName(ExchangePort.EnvVar)
    exchangeEnv.setValue(ExchangePort.of(quackPort).toString)
    envs.add(exchangeEnv)
    val nodeIdEnv = new EnvVar()
    nodeIdEnv.setName(NodeSecretFiles.NodeIdEnv)
    nodeIdEnv.setValue(spec.nodeId)
    envs.add(nodeIdEnv)
    // Plain env like the node id: the policy and the limits are the manager's, not secrets.
    (nodeExtensions.env ++ nodeFiles.env ++ nodeAuthzLimits.env).toList.sorted.foreach {
      case (k, v) =>
        val e = new EnvVar()
        e.setName(k)
        e.setValue(v)
        envs.add(e)
    }

    val containerPort = new ContainerPort()
    containerPort.setName("quack")
    containerPort.setContainerPort(quackPort)
    val exchangePort = new ContainerPort()
    exchangePort.setName("exchange")
    exchangePort.setContainerPort(ExchangePort.of(quackPort))

    // Base pod: gated template, else built from scratch.
    val templated =
      spec.podTemplateYaml
        .filter(_ => podTemplateEnabled)
        .filter(_.nonEmpty)
        .map(yaml => Serialization.unmarshal(yaml, classOf[Pod]))
    if spec.podTemplateYaml.exists(_.nonEmpty) && !podTemplateEnabled then
      logger.warn(
        s"pool ${spec.poolKey} has a pod template but QOD_POD_TEMPLATE_ENABLED is off; using the built-in pod shape"
      )

    val pod     = templated.getOrElse(new Pod())
    val podSpec = Option(pod.getSpec).getOrElse(new PodSpec())
    pod.setSpec(podSpec)
    serviceAccount.foreach(podSpec.setServiceAccountName)
    // A node never calls the Kubernetes API, and the account is usually the manager's, which reads
    // every Secret of the namespace: no token in a pod where SQL can read files, whatever a pod
    // template says. A token projected for IRSA or workload identity is a mount of its own.
    podSpec.setAutomountServiceAccountToken(false)

    // Locate or create the quack container.
    val containers = Option(podSpec.getContainers).map(_.asScala.toList).getOrElse(Nil)
    val quack      = containers.find(_.getName == "quack").getOrElse {
      val c = new Container()
      c.setName("quack")
      c
    }
    quack.setImage(image)
    quack.setEnv(envs)
    quack.setPorts(java.util.List.of(containerPort, exchangePort))

    // Structured cpu/memory become request=limit on the quack container,
    // overwriting any template resources. Only-provided keys are set.
    val reqs = new java.util.HashMap[String, Quantity]()
    spec.cpu.filter(_.nonEmpty).foreach(v => reqs.put("cpu", new Quantity(v)))
    spec.memory.filter(_.nonEmpty).foreach(v => reqs.put("memory", new Quantity(v)))
    if !reqs.isEmpty then
      val rr = new ResourceRequirements()
      rr.setRequests(new java.util.HashMap(reqs))
      rr.setLimits(new java.util.HashMap(reqs))
      quack.setResources(rr)

    val others = containers.filterNot(_.getName == "quack")
    podSpec.setContainers((quack :: others).asJava)

    // Apply the cohort's placement, if any. Empty selector + empty
    // tolerations leaves the default scheduler in charge -- same as
    // a pool created without explicit cohorts.
    if spec.placement.nodeSelector.nonEmpty then
      podSpec.setNodeSelector(spec.placement.nodeSelector.asJava)
    if spec.placement.tolerations.nonEmpty then
      val tols = new java.util.ArrayList[Toleration]()
      spec.placement.tolerations.foreach { t =>
        val tol = new Toleration()
        tol.setKey(t.key)
        tol.setOperator(t.operator)
        t.value.foreach(tol.setValue)
        t.effect.foreach(tol.setEffect)
        tols.add(tol)
      }
      podSpec.setTolerations(tols)

    // Default security posture: runAsNonRoot pod identity + seccomp RuntimeDefault at the pod
    // level, no privilege escalation + all capabilities dropped + read-only rootfs on the quack
    // container. A pod template's own securityContext fields win field-by-field -- only the
    // fields the template left null are filled in with the default, so an operator's
    // stricter/looser override on a specific field survives untouched. The non-root uid with every
    // capability dropped is also what keeps spawn-quack-node.sh's 0500 secret directory read-only
    // (root with CAP_DAC_OVERRIDE could write it; its marker file still holds, and the script WARNs).
    podSpec.setSecurityContext(mergedPodSecurityContext(Option(podSpec.getSecurityContext)))
    quack.setSecurityContext(mergedContainerSecurityContext(Option(quack.getSecurityContext)))

    // /tmp and /duckdb-tmp as emptyDir volumes -- readOnlyRootFilesystem above means DuckDB's
    // scratch space and any incidental /tmp usage need a writable mount. Skipped when the
    // template already declares a volume/mount of the same name/path.
    ensureEmptyDirVolumes(podSpec)
    ensureEmptyDirMounts(quack)
    ensureSecretsVolume(podSpec, quack, secretsVolume(spec))

    // Identity metadata overlay (always ours).
    val meta = Option(pod.getMetadata).getOrElse(new ObjectMeta())
    meta.setName(spec.nodeId)
    meta.setLabels(buildLabels(spec))
    pod.setMetadata(meta)
    pod

  /** Fill in the default pod-level security posture, but let any field the (possibly
    * template-provided) `existing` context already set win. Mutates and returns `existing` when
    * present so unrelated fields the template set (e.g. `supplementalGroups`) survive untouched.
    */
  private def mergedPodSecurityContext(existing: Option[PodSecurityContext]): PodSecurityContext =
    val psc = existing.getOrElse(new PodSecurityContext())
    if psc.getRunAsNonRoot == null then psc.setRunAsNonRoot(true)
    if psc.getRunAsUser == null then psc.setRunAsUser(runAsUser)
    if psc.getFsGroup == null then psc.setFsGroup(runAsUser)
    if psc.getSeccompProfile == null then
      val seccomp = new SeccompProfile()
      seccomp.setType("RuntimeDefault")
      psc.setSeccompProfile(seccomp)
    psc

  /** Same field-by-field merge as [[mergedPodSecurityContext]], for the quack container. */
  private def mergedContainerSecurityContext(existing: Option[SecurityContext]): SecurityContext =
    val sc = existing.getOrElse(new SecurityContext())
    if sc.getAllowPrivilegeEscalation == null then sc.setAllowPrivilegeEscalation(false)
    if sc.getReadOnlyRootFilesystem == null then sc.setReadOnlyRootFilesystem(true)
    if sc.getCapabilities == null then
      val caps = new Capabilities()
      caps.setDrop(java.util.List.of("ALL"))
      sc.setCapabilities(caps)
    sc

  /** The read-only projected volume carrying every [[NodeSecretFiles.Keys]] value the node needs,
    * one file per key named after it: the per-pod token Secret, the per-pool node-env Secret
    * ([[nodeEnvSecretValues]]), the per-pool federation Secret and the per-pod object-store Secret,
    * each only when start() creates it. Mode 0400; `fsGroup` is always set
    * ([[mergedPodSecurityContext]] defaults it to `k8s.runAsUser` when the template sets none), so
    * kubelet makes them 0440 root:fsGroup, readable by the node's uid through that supplementary
    * group.
    */
  private def secretsVolume(spec: NodeSpec): Volume =
    def projection(secretName: String, items: Seq[(String, String)]): VolumeProjection =
      val sp = new SecretProjection()
      sp.setName(secretName)
      sp.setOptional(false)
      sp.setItems(items.map { case (key, path) =>
        val ktp = new KeyToPath()
        ktp.setKey(key)
        ktp.setPath(path)
        ktp
      }.asJava)
      val vp = new VolumeProjection()
      vp.setSecret(sp)
      vp
    val nodeEnvItems = nodeEnvSecretValues(spec).keys.toSeq
      .flatMap(k => NodeSecretFiles.canonical(k).map(c => (c, k)))
      .groupBy(_._1)
      .map { case (c, ks) => (ks.find(_._2 == c).getOrElse(ks.head)._2, c) }
      .toSeq
      .sortBy(_._2)
    val sources =
      Seq(
        projection(
          tokenSecretNameFor(spec.nodeId),
          Seq(
            TokenSecretKeyPath,
            KubernetesQuackBackend.AuthzKeySecretKey  -> NodeSecretFiles.AuthzKey,
            KubernetesQuackBackend.InitNonceSecretKey -> NodeSecretFiles.InitNonceKey
          ) ++ Option.when(postgresEnv.contains("PGSSLROOTCERT"))(
            KubernetesQuackBackend.PgRootCertSecretKey -> KubernetesQuackBackend.PgRootCertSecretKey
          )
        )
      ) ++
        Option.when(nodeEnvItems.nonEmpty)(
          projection(nodeEnvSecretNameFor(spec.poolKey), nodeEnvItems)
        ) ++
        Option.when(initSqlValues(spec).nonEmpty)(
          projection(
            secretNameFor(spec.poolKey),
            initSqlValues(spec).keys.toSeq.sorted.map(k => k -> k)
          )
        ) ++
        Option.when(spec.objectStoreSql.nonEmpty)(
          projection(
            objectStoreSecretNameFor(spec.nodeId),
            Seq(KubernetesQuackBackend.ObjectStoreSecretKey -> "objectStoreSql")
          )
        )
    val projected = new ProjectedVolumeSource()
    projected.setDefaultMode(Integer.valueOf(KubernetesQuackBackend.SecretsFileMode))
    projected.setSources(sources.asJava)
    val v = new Volume()
    v.setName(KubernetesQuackBackend.SecretsVolumeName)
    v.setProjected(projected)
    v

  private val TokenSecretKeyPath: (String, String) =
    KubernetesQuackBackend.TokenSecretKey -> NodeSecretFiles.TokenKey

  /** Install [[secretsVolume]] on the pod and mount it read-only on the quack container, replacing
    * any template volume / mount of the same name or path: the manager owns this one.
    */
  private def ensureSecretsVolume(podSpec: PodSpec, quack: Container, volume: Volume): Unit =
    val volumes = Option(podSpec.getVolumes).map(_.asScala.toList).getOrElse(Nil)
    podSpec.setVolumes(
      (volumes.filterNot(_.getName == volume.getName) :+ volume).asJava
    )
    val mounts = Option(quack.getVolumeMounts).map(_.asScala.toList).getOrElse(Nil)
    val vm     = new VolumeMount()
    vm.setName(volume.getName)
    vm.setMountPath(KubernetesQuackBackend.SecretsMountPath)
    vm.setReadOnly(true)
    quack.setVolumeMounts(
      (mounts.filterNot(m =>
        m.getName == volume.getName || m.getMountPath == KubernetesQuackBackend.SecretsMountPath
      ) :+ vm).asJava
    )

  /** Add the `tmp` / `duckdb-tmp` emptyDir volumes to the pod spec, skipping any name the template
    * already declares.
    */
  private def ensureEmptyDirVolumes(podSpec: PodSpec): Unit =
    val existingVolumes = Option(podSpec.getVolumes).map(_.asScala.toList).getOrElse(Nil)
    val existingNames   = existingVolumes.map(_.getName).toSet
    val toAdd           = KubernetesQuackBackend.emptyDirVolumes.filterNot { case (name, _) =>
      existingNames.contains(name)
    }
    if toAdd.nonEmpty then
      val vols = new java.util.ArrayList[Volume](existingVolumes.asJava)
      toAdd.foreach { case (name, _) =>
        val v = new Volume()
        v.setName(name)
        v.setEmptyDir(new EmptyDirVolumeSource())
        vols.add(v)
      }
      podSpec.setVolumes(vols)

  /** Mount the `tmp` / `duckdb-tmp` emptyDir volumes on the quack container, skipping any mount
    * path the template already declares.
    */
  private def ensureEmptyDirMounts(quack: Container): Unit =
    val existingMounts = Option(quack.getVolumeMounts).map(_.asScala.toList).getOrElse(Nil)
    val existingPaths  = existingMounts.map(_.getMountPath).toSet
    val toAdd          = KubernetesQuackBackend.emptyDirVolumes.filterNot { case (_, path) =>
      existingPaths.contains(path)
    }
    if toAdd.nonEmpty then
      val mounts = new java.util.ArrayList[VolumeMount](existingMounts.asJava)
      toAdd.foreach { case (name, path) =>
        val vm = new VolumeMount()
        vm.setName(name)
        vm.setMountPath(path)
        mounts.add(vm)
      }
      quack.setVolumeMounts(mounts)

  private def buildService(spec: NodeSpec): Service =
    val svcPort = new ServicePort()
    svcPort.setName("quack")
    svcPort.setPort(quackPort)
    svcPort.setTargetPort(new IntOrString(quackPort))
    val exchangeSvcPort = new ServicePort()
    exchangeSvcPort.setName("exchange")
    exchangeSvcPort.setPort(ExchangePort.of(quackPort))
    exchangeSvcPort.setTargetPort(new IntOrString(ExchangePort.of(quackPort)))

    val selector = new java.util.HashMap[String, String]()
    selector.put(labelKey, labelValue)
    selector.putAll(poolLabels(spec.poolKey))
    // Pin the Service to exactly one pod by its unique node id. Without
    // this the selector matches every pod in the pool, producing fan-out
    // routing across pods and intermittent auth-token mismatches at the
    // manager call site.
    selector.put("quack-node-id", spec.nodeId)

    val svcSpec = new ServiceSpec()
    svcSpec.setSelector(selector)
    svcSpec.setPorts(java.util.List.of(svcPort, exchangeSvcPort))
    svcSpec.setType(serviceType)

    val svcLabels = new java.util.HashMap[String, String]()
    svcLabels.put(labelKey, labelValue)

    val meta = new ObjectMeta()
    meta.setName(spec.nodeId)
    meta.setLabels(svcLabels)

    val svc = new Service()
    svc.setMetadata(meta)
    svc.setSpec(svcSpec)
    svc

  def start(spec: NodeSpec): IO[RunningNode] =
    // Which resources THIS call created, so partial-start cleanup never tears down a
    // Terminating incumbent's resources after a 409'd create.
    val created = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    // The incumbent's token and CA, captured before ensureTokenSecret's createOr overwrites
    // them, so a failed start can restore them (see cleanupPartialStart).
    val priorTokenSecretValue =
      new java.util.concurrent.atomic.AtomicReference[Option[String]](None)
    val priorRootCertValue =
      new java.util.concurrent.atomic.AtomicReference[Option[String]](None)
    val run = IO.blocking {
      // Read before changing any Kubernetes resource: a deleted or unreadable bundle must never
      // leave a new pod whose PGSSLROOTCERT refers to a file that cannot be projected.
      val rootCert = postgresEnv.get("PGSSLROOTCERT").map(p => Files.readString(Paths.get(p)))
      val token    = LocalQuackBackend.randomToken()
      tokens.put(spec.nodeId, token)

      // All referenced Secrets must exist before pod create -- kubelet
      // rejects a pod whose env.valueFrom references a missing Secret.
      // ensureTokenSecret also makes the bearer string recoverable after
      // manager restart.
      val existingTokenSecret =
        Option(
          client.secrets
            .inNamespace(namespace)
            .withName(tokenSecretNameFor(spec.nodeId))
            .get()
        )
      val tokenSecretExisted = existingTokenSecret.isDefined
      // Same value discoverExisting would recover on a manager restart -- captured now so a
      // failed start can put it back rather than leaving the rotated value in place.
      existingTokenSecret.foreach { s =>
        priorTokenSecretValue.set(readTokenFromSecret(s))
        priorRootCertValue.set(readSecretValue(s, KubernetesQuackBackend.PgRootCertSecretKey))
      }
      ensureTokenSecret(spec.nodeId, token, rootCert)
      // An overwritten pre-existing Secret must survive cleanup (it may be an incumbent's
      // live credentials, e.g. a racing start against a still-running node).
      if !tokenSecretExisted then created.add("tokenSecret")
      val initSql = initSqlValues(spec)
      if initSql.nonEmpty then ensureFederationSecret(spec.poolKey, initSql)
      // Per-pool like the federation Secret above, and deliberately NOT tracked in `created`: it is
      // shared by every pod of the pool, so a partial-start rollback must not delete it out from
      // under a live sibling. stop() GCs it with the pool's last pod.
      val nodeEnvValues = nodeEnvSecretValues(spec)
      if nodeEnvValues.nonEmpty then ensureNodeEnvSecret(spec.poolKey, nodeEnvValues)
      if spec.objectStoreSql.nonEmpty then
        val objectStoreSecretExisted = client.secrets
          .inNamespace(namespace)
          .withName(objectStoreSecretNameFor(spec.nodeId))
          .get() != null
        ensureObjectStoreSecret(spec.nodeId, spec.objectStoreSql)
        // Same reasoning as the token Secret above: don't roll back an incumbent's Secret.
        if !objectStoreSecretExisted then created.add("objectStoreSecret")

      val pod        = buildPod(spec, token)
      val createdPod = createPodRetrying409(pod, spec.nodeId)
      created.add("pod")
      waitReady(createdPod)

      val svc        = buildService(spec)
      val svcExisted = client.services.inNamespace(namespace).withName(spec.nodeId).get() != null
      // Out-of-band pod death (a `kubectl delete pod`, an eviction, a node drain) leaves the
      // Service behind even though the Pod is gone; a respawn on the same deterministic nodeId
      // must not 409 on a Service that's still there, so this create falls back to a JSON merge
      // patch of the existing one. A patch, never an update (a PUT): the chart's Role grants
      // `patch` on services and not `update`, so an update was refused and every respawn of a
      // pod deleted on its own failed, rolling its new pod back. A merge patch leaves what the
      // API server filled in (clusterIP, ipFamilies) as it is. Same reasoning as the token
      // Secret: a pre-existing Service must survive cleanup (it may be an incumbent's).
      client.services
        .inNamespace(namespace)
        .resource(svc)
        .createOr(o =>
          o.patch(
            io.fabric8.kubernetes.client.dsl.base.PatchContext
              .of(io.fabric8.kubernetes.client.dsl.base.PatchType.JSON_MERGE)
          )
        )
      if !svcExisted then created.add("service")
      // This pod reads the current names: it may have been the last to read the old ones.
      try collectUnread(supersededSecrets(spec.poolKey), stopping = None)
      catch
        case e: Throwable =>
          logger.warn(s"collecting old-named Secrets of ${spec.poolKey} failed: ${e.getMessage}")

      RunningNode(
        nodeId = spec.nodeId,
        poolKey = spec.poolKey,
        role = spec.role,
        host = s"${spec.nodeId}.$namespace.svc.cluster.local",
        port = quackPort,
        token = token,
        pid = None,
        podName = Some(spec.nodeId),
        startedAt = RunningNode.startStamp(Instant.now()),
        maxConcurrent = spec.maxConcurrent
      )
    }
    // If anything after the first resource is created fails (waitReady
    // timeout, API error) or the spawn is cancelled, roll back the pod,
    // Service and per-pod token Secret this call created before the error
    // propagates. Without this the orphaned pod keeps the deterministic
    // nodeId, and the next reconcile respawn hits an already-exists
    // conflict on pod create -- the pool never recovers.
    run
      .onError { case e =>
        cleanupPartialStart(
          spec,
          e.toString,
          created,
          priorTokenSecretValue.get(),
          priorRootCertValue.get()
        )
      }
      .onCancel(
        IO.defer {
          cleanupPartialStart(
            spec,
            "start cancelled",
            created,
            priorTokenSecretValue.get(),
            priorRootCertValue.get()
          )
        }
      )

  /** Create the pod, absorbing one 409 conflict against a Terminating twin: poll (bounded by
    * `stopTimeoutSec`) until the old pod object is gone, then create again. A second failure
    * propagates.
    */
  private def createPodRetrying409(pod: Pod, nodeId: String): Pod =
    try client.pods.inNamespace(namespace).resource(pod).create()
    catch
      case e: io.fabric8.kubernetes.client.KubernetesClientException if e.getCode == 409 =>
        logger.warn(
          s"pod $nodeId create conflicted (terminating twin?); waiting up to ${stopTimeoutSec}s"
        )
        val deadline = System.nanoTime() + stopTimeoutSec.toLong * 1000000000L
        while client.pods.inNamespace(namespace).withName(nodeId).get() != null
          && System.nanoTime() < deadline
        do Thread.sleep(500)
        client.pods.inNamespace(namespace).resource(pod).create()

  private def waitReady(p: Pod): Unit =
    // fabric8's waitUntilCondition sits on a watch + readiness predicate
    // and returns as soon as the predicate flips. Shares `readPodReady`
    // with `isAlive` so the readiness contract is consistent.
    val name = p.getMetadata.getName
    try
      client.pods
        .inNamespace(namespace)
        .withName(name)
        .waitUntilCondition(
          pod => pod != null && readPodReady(pod),
          startupTimeoutSec.toLong,
          java.util.concurrent.TimeUnit.SECONDS
        )
    catch
      case _: io.fabric8.kubernetes.client.KubernetesClientTimeoutException =>
        sys.error(s"pod $name not ready in ${startupTimeoutSec}s")

  /** Best-effort rollback of the per-node resources a failed [[start]] created for `spec`.
    *
    * Deletes the Service, the Pod, the per-pod token Secret and the per-pod object-store Secret by
    * the exact names this call created (all derived from `spec.nodeId`, matching [[buildService]] /
    * [[buildPod]] / [[tokenSecretNameFor]] / [[objectStoreSecretNameFor]]), gated by the `created`
    * set this call's [[start]] populated as each resource actually came into existence. That gate
    * is what keeps a 409'd pod create (Task 4: a Terminating incumbent still occupying the
    * deterministic name) from having its rollback delete the incumbent's own pod/service/secrets --
    * this call never created them, so `created` never marks them, so cleanup leaves them alone.
    * Every delete is swallowed and logged so cleanup can never mask the original spawn failure.
    *
    * The token Secret needs one more step than a plain "leave it alone": when it pre-existed (not
    * in `created`), `ensureTokenSecret` still overwrote its value in place before the pod create
    * failed, so the incumbent pod's still-live env now points at a Secret holding this failed
    * attempt's token instead of its own. `priorTokenSecretValue` carries the value `start` captured
    * before that overwrite; restoring it here is what keeps `discoverExisting` matching the
    * incumbent's token after a manager restart. Its original CA is restored too: a failed
    * replacement must not change the trust used by an incumbent's later libpq connections.
    *
    * The per-POOL Secrets (federation `qod-fedsql-...` and node-env `qod-nodeenv-...`) are
    * intentionally left out of the `created` gate and never deleted here: they are shared by every
    * pod of the pool, so deleting one on a single node's failure could break sibling pods that
    * reference it. Both are GC'd by [[stop]] when the pool's last pod goes away.
    */
  private def cleanupPartialStart(
      spec: NodeSpec,
      reason: String,
      created: java.util.Set[String],
      priorTokenSecretValue: Option[String],
      priorRootCertValue: Option[String]
  ): IO[Unit] = IO.blocking {
    val mine = created.asScala.toSet
    logger.warn(
      s"start() for pod ${spec.nodeId} failed ($reason); rolling back created resources: " +
        mine.mkString(", ")
    )
    if mine("service") then
      deleteQuietly("service", spec.nodeId) {
        client.services.inNamespace(namespace).withName(spec.nodeId).delete()
      }
    if mine("pod") then
      deleteQuietly("pod", spec.nodeId) {
        client.pods.inNamespace(namespace).withName(spec.nodeId).delete()
      }
    if mine("tokenSecret") then
      deleteQuietly("token secret", tokenSecretNameFor(spec.nodeId)) {
        client.secrets.inNamespace(namespace).withName(tokenSecretNameFor(spec.nodeId)).delete()
      }
    else
      // Pre-existing Secret this call rotated: the incumbent pod's env still carries the
      // pre-rotation token, so discoverExisting must keep matching it. Restore, don't delete.
      priorTokenSecretValue.foreach { prior =>
        deleteQuietly("token secret restore", tokenSecretNameFor(spec.nodeId)) {
          ensureTokenSecret(spec.nodeId, prior, priorRootCertValue)
        }
      }
    if mine("objectStoreSecret") then
      deleteQuietly("object-store secret", objectStoreSecretNameFor(spec.nodeId)) {
        client.secrets
          .inNamespace(namespace)
          .withName(objectStoreSecretNameFor(spec.nodeId))
          .delete()
      }
    tokens.remove(spec.nodeId)
    ()
  }

  /** Run a delete, swallowing and logging any failure so partial-start cleanup never throws. */
  private def deleteQuietly(kind: String, name: String)(op: => Any): Unit =
    try
      op
      ()
    catch
      case e: Throwable =>
        logger.warn(s"partial-start cleanup: failed to delete $kind $name: ${e.getMessage}")

  def stop(key: PoolKey, nodeId: String): IO[Unit] = IO.blocking {
    client.services.inNamespace(namespace).withName(nodeId).delete()
    // withTimeout makes fabric8 wait until the pod object is actually gone, so a
    // delete-then-recreate roll (restartNode) can't 409 against its own Terminating
    // twin. On timeout we proceed: the caller's teardown is best-effort and start()
    // retries a 409'd create (Task 4).
    try
      client.pods
        .inNamespace(namespace)
        .withName(nodeId)
        .withTimeout(stopTimeoutSec.toLong, java.util.concurrent.TimeUnit.SECONDS)
        .delete()
    catch
      case _: io.fabric8.kubernetes.client.KubernetesClientTimeoutException =>
        logger.warn(s"pod $nodeId still terminating after ${stopTimeoutSec}s; proceeding")
    deleteNodeSecrets(nodeId)
    collectPoolSecrets(key, nodeId)
  }

  /** By namespace and name, whatever its labels: a release may run with another `podLabel`, whose
    * pods [[liveNodeIds]] does not list.
    */
  override def removeAbsent(key: PoolKey, nodeId: String): IO[Boolean] = IO.blocking {
    val absent = client.pods.inNamespace(namespace).withName(nodeId).get() == null
    if absent then
      client.services.inNamespace(namespace).withName(nodeId).delete()
      deleteNodeSecrets(nodeId)
      collectPoolSecrets(key, nodeId)
    absent
  }

  private def deleteNodeSecrets(nodeId: String): Unit =
    // Token and object-store Secrets both track the pod 1:1, so we can drop
    // them right away. Idempotent on missing (e.g. an externally-stopped pod
    // whose Secrets a previous reconcile already cleaned up, or a pool with
    // no per-db object-store credentials at all).
    client.secrets.inNamespace(namespace).withName(tokenSecretNameFor(nodeId)).delete()
    client.secrets.inNamespace(namespace).withName(objectStoreSecretNameFor(nodeId)).delete()
    tokens.remove(nodeId)
    ()

  private def collectPoolSecrets(key: PoolKey, nodeId: String): Unit =
    // Per-pool Secret GC (federation + node-env) is pure bookkeeping: a failure here (apiserver
    // blip on the label-list) must not abort a stop whose pod delete already succeeded. The pool key
    // comes from the caller, never from pod labels, so the GC works when the pod is
    // already gone; the filterNots drop the just-deleted pod (apiserver propagation lag)
    // and Terminating siblings. Only manager-owned pods count (managed-by label, matching
    // liveNodeIds / discoverExisting): an unmanaged pod wearing the pool labels must not
    // keep the Secret alive.
    try
      val remaining = client.pods
        .inNamespace(namespace)
        .withLabel(labelKey, labelValue)
        .withLabels(poolLabels(key))
        .list()
        .getItems
        .asScala
        .toList
        .filterNot(p => p.getMetadata.getName == nodeId)
        .filterNot(p => Option(p.getMetadata.getDeletionTimestamp).exists(_.nonEmpty))
      // This release's own stay while the pool has pods; every other one goes once no pod reads it.
      val kept =
        if remaining.isEmpty then Nil else List(secretNameFor(key), nodeEnvSecretNameFor(key))
      collectUnread(
        (releaseSecrets(key) ++ supersededSecrets(key)).filterNot(kept.contains),
        stopping = Some(nodeId)
      )
    catch
      case e: Throwable =>
        logger.warn(s"per-pool secret GC for $key failed (non-fatal): ${e.getMessage}")

  /** Every Secret a pod of the namespace still reads, whichever way it reads it, whoever started
    * it. `stopping` is a pod on its way out, which may still be listed.
    */
  private def secretsInUse(stopping: Option[String]): Set[String] =
    client.pods
      .inNamespace(namespace)
      .list()
      .getItems
      .asScala
      .toList
      .filterNot(p => stopping.contains(p.getMetadata.getName))
      .filterNot(p => Option(p.getMetadata.getDeletionTimestamp).exists(_.nonEmpty))
      .flatMap(referencedSecretNames)
      .toSet

  /** `key`'s per-pool Secrets of every release that the namespace holds, by their labels: this
    * release's own, and those of another whose last pod this manager stops.
    */
  private def releaseSecrets(key: PoolKey): List[String] =
    val names = KubernetesQuackBackend.PerPoolSecretPrefixes
      .map(KubernetesQuackBackend.perPoolSecretName(_, key))
    client.secrets
      .inNamespace(namespace)
      .withLabel(labelKey, labelValue)
      .withLabels(poolLabels(key))
      .list()
      .getItems
      .asScala
      .toList
      .map(_.getMetadata.getName)
      .filter(s => names.exists(n => s.startsWith(n) && s.drop(n.length).matches("(--p[0-9]+)?")))

  /** `key`'s per-pool Secrets under the names earlier releases wrote and this one does not. */
  private def supersededSecrets(key: PoolKey): List[String] =
    KubernetesQuackBackend.PerPoolSecretPrefixes
      .flatMap(supersededSecretNames(_, key))
      .filter(name =>
        Option(client.secrets.inNamespace(namespace).withName(name).get())
          .flatMap(s => Option(s.getMetadata.getLabels))
          .exists(_.get(labelKey) == labelValue)
      )

  private def supersededSecretNames(prefix: String, key: PoolKey): List[String] =
    KubernetesQuackBackend.legacyPerPoolSecretName(prefix, key) ::
      nodeOwner.map(_ => KubernetesQuackBackend.perPoolSecretName(prefix, key)).toList

  /** Remove the Secrets of `names` no pod reads. No start writes a superseded one any more, so a
    * pool restarted one node at a time would otherwise keep them for ever. A pod started by an
    * earlier release reads them by name for as long as it lives, and never loses them here; two
    * pools could share a legacy name, so a pod of either keeps it.
    */
  private def collectUnread(names: List[String], stopping: Option[String]): Unit =
    if names.nonEmpty then
      val inUse = secretsInUse(stopping)
      names.distinct.filterNot(inUse).foreach { name =>
        client.secrets.inNamespace(namespace).withName(name).delete()
        logger.info(s"removed Secret $name: no pod reads it any more")
      }

  /** The pools, by their labels, of the per-pool Secrets no pod reads: one list of the Secrets and
    * one of the pods.
    */
  override def unreadCredentialPools(): IO[Set[PoolKey]] = IO.blocking {
    val secrets = client.secrets
      .inNamespace(namespace)
      .withLabel(labelKey, labelValue)
      .list()
      .getItems
      .asScala
      .toList
      .filter(s =>
        KubernetesQuackBackend.PerPoolSecretPrefixes
          .exists(p => s.getMetadata.getName.startsWith(s"$p-"))
      )
    val inUse = secretsInUse(stopping = None)
    secrets
      .filterNot(s => inUse(s.getMetadata.getName))
      .flatMap { s =>
        val labels =
          Option(s.getMetadata.getLabels).map(_.asScala.toMap).getOrElse(Map.empty[String, String])
        for
          tenant   <- labels.get("quack-tenant")
          tenantDb <- labels.get("quack-tenant-db")
          pool     <- labels.get("quack-pool")
        yield PoolKey(
          PoolLabelValue.decode(tenant),
          PoolLabelValue.decode(tenantDb),
          PoolLabelValue.decode(pool)
        )
      }
      .toSet
  }

  /** Every release's, this one's included: under the pool's lock no start is between writing a
    * Secret and creating its pod, and a start writes them again.
    */
  override def collectUnreadCredentials(key: PoolKey): IO[Unit] = IO.blocking {
    collectUnread(releaseSecrets(key) ++ supersededSecrets(key), stopping = None)
  }

  /** The sensitive subset of a spec's metastore, i.e. exactly the entries delivered through the
    * per-pool node-env Secret. The ONE place this subset is computed: [[buildPod]] uses it to strip
    * those keys from the plain env and to emit the matching `secretKeyRef`s, and [[start]] uses it
    * to fill the Secret. Deriving both from here is what makes it impossible for a pod to reference
    * a Secret key the Secret does not hold (kubelet would reject such a pod), or for an empty
    * Secret to be created for a tenant-db that carries neither key.
    */
  private def nodeEnvSecretValues(spec: NodeSpec): Map[String, String] =
    // Case-insensitive, like `HandlerResolvers.redactPassword` and
    // `PoolSupervisor.mergeSecretKeys`: a metastore key spelled `PgPassword` is redacted from every
    // API response by those two, so it must not be the one spelling that lands in a pod spec as a
    // plain EnvVar. The key keeps its original spelling in the Secret; the volume maps it to the
    // canonical file name the script reads. Only the metastore's own secrets (NodeMetastore): a
    // metastore holds no cloud credential.
    val fromMetastore = NodeMetastore.secrets(spec.metastore)
    // The manager's own object-store credentials, forwarded as env before: now Secret-backed.
    val fromManager = NodeSecretFiles.CloudCredKeys
      .flatMap(k => readEnv(k).filter(_.nonEmpty).map(k -> _))
    fromMetastore ++ fromManager

  /** K8s Secret name for a pool's sensitive node env values. Per-pool, not per-pod: every pod of a
    * pool attaches the same tenant-db with the same credentials.
    */
  private def nodeEnvSecretNameFor(key: PoolKey): String =
    KubernetesQuackBackend.perPoolSecretName(
      KubernetesQuackBackend.NodeEnvSecretPrefix,
      key,
      nodeOwner
    )

  /** K8s Secret name for a pool's federation SQL. */
  private def secretNameFor(key: PoolKey): String =
    KubernetesQuackBackend.perPoolSecretName(
      KubernetesQuackBackend.FederationSecretPrefix,
      key,
      nodeOwner
    )

  /** K8s Secret name for a node's bearer token. `nodeId` is already RFC-1123 safe (see
    * [[ai.starlake.quack.ondemand.PoolSupervisor.nodeId]]), so the prefix is the only addition.
    */
  private def tokenSecretNameFor(nodeId: String): String = s"qod-token-$nodeId"

  /** K8s Secret name for a node's per-database object-store `CREATE SECRET` SQL. Same RFC-1123
    * reasoning as [[tokenSecretNameFor]].
    */
  private def objectStoreSecretNameFor(nodeId: String): String = s"qod-store-$nodeId"

  /** Create-or-replace the per-pod token Secret. Same pattern as [[ensureFederationSecret]] -- must
    * run before pod create so kubelet sees the Secret when validating the pod's
    * `env.valueFrom.secretKeyRef`. Idempotent across spawn retries.
    */
  private def ensureTokenSecret(nodeId: String, token: String, rootCert: Option[String]): Unit =
    val meta = new ObjectMeta()
    meta.setName(tokenSecretNameFor(nodeId))
    val labels = new java.util.HashMap[String, String]()
    labels.put(labelKey, labelValue)
    labels.put("quack-node-id", nodeId)
    meta.setLabels(labels)
    val secret = new Secret()
    secret.setMetadata(meta)
    val data = new java.util.HashMap[String, String]()
    data.put(KubernetesQuackBackend.TokenSecretKey, token)
    data.put(KubernetesQuackBackend.AuthzKeySecretKey, nodeKeys.keyHex(nodeId))
    // A fresh init marker nonce on every write (a restore of an incumbent's token included): each
    // start of the pod's container reads the one the Secret holds then.
    data.put(KubernetesQuackBackend.InitNonceSecretKey, NodeSecretFiles.newInitNonce())
    rootCert.foreach(pem => data.put(KubernetesQuackBackend.PgRootCertSecretKey, pem))
    secret.setStringData(data)
    client.secrets.inNamespace(namespace).resource(secret).createOr(r => r.update())
    ()

  /** Create-or-replace the per-pod object-store Secret. Same pattern as [[ensureTokenSecret]] --
    * must run before pod create so kubelet sees the Secret when validating the pod's
    * `env.valueFrom.secretKeyRef`. Idempotent across spawn retries. Called only when
    * `spec.objectStoreSql` is non-empty (a tenant-db with no per-db object-store credentials never
    * gets this Secret).
    */
  private def ensureObjectStoreSecret(nodeId: String, sql: String): Unit =
    val meta = new ObjectMeta()
    meta.setName(objectStoreSecretNameFor(nodeId))
    val labels = new java.util.HashMap[String, String]()
    labels.put(labelKey, labelValue)
    labels.put("quack-node-id", nodeId)
    meta.setLabels(labels)
    val secret = new Secret()
    secret.setMetadata(meta)
    val data = new java.util.HashMap[String, String]()
    data.put(KubernetesQuackBackend.ObjectStoreSecretKey, sql)
    secret.setStringData(data)
    client.secrets.inNamespace(namespace).resource(secret).createOr(r => r.update())
    ()

  /** Create-or-replace the per-pool node-env Secret holding the sensitive metastore values. Same
    * pattern and the same ordering constraint as [[ensureFederationSecret]]: kubelet rejects a pod
    * referencing a missing Secret, so this MUST run before pod create. Idempotent across spawn
    * retries. Called only when [[nodeEnvSecretValues]] is non-empty -- an in-memory tenant-db has
    * neither key, and an empty Secret referenced by a `secretKeyRef` would fail the pod.
    */
  private def ensureNodeEnvSecret(key: PoolKey, values: Map[String, String]): Unit =
    val meta = new ObjectMeta()
    meta.setName(nodeEnvSecretNameFor(key))
    val labels = new java.util.HashMap[String, String]()
    labels.put(labelKey, labelValue)
    labels.putAll(poolLabels(key))
    nodeOwner.foreach(p => labels.put(KubernetesQuackBackend.NodeProtocolLabel, p.toString))
    meta.setLabels(labels)
    val secret = new Secret()
    secret.setMetadata(meta)
    val data = new java.util.HashMap[String, String]()
    values.foreach { case (k, v) => data.put(k, v) }
    secret.setStringData(data)
    writeSecret(secret)

  /** Create-or-replace the per-pool federation Secret. Content is `stringData` (UTF-8, kubelet
    * base64-encodes); kubelet rejects pods that reference a missing Secret so this MUST run before
    * pod create. Idempotent -- fabric8's `resource(...).createOr(replace)` mirrors a kubectl-apply.
    * Concurrent ensure-calls for the same pool take turns ([[writeSecret]]), as fabric8 does not
    * retry an update the API server refuses for a stale version.
    */
  /** The pool's init SQL Secret ([[secretNameFor]]): its non-empty values by key, which is also
    * each file's name in the secrets volume (the names the spawn script reads).
    */
  private def initSqlValues(spec: NodeSpec): Map[String, String] =
    (Map(KubernetesQuackBackend.FederationSecretKey -> spec.extraSetupSql) ++
      NodeSecretFiles.tenantInitFiles(spec)).filter(_._2.nonEmpty)

  private def ensureFederationSecret(key: PoolKey, values: Map[String, String]): Unit =
    val name = secretNameFor(key)
    val meta = new ObjectMeta()
    meta.setName(name)
    val labels = new java.util.HashMap[String, String]()
    labels.put(labelKey, labelValue)
    labels.putAll(poolLabels(key))
    nodeOwner.foreach(p => labels.put(KubernetesQuackBackend.NodeProtocolLabel, p.toString))
    meta.setLabels(labels)
    val secret = new Secret()
    secret.setMetadata(meta)
    val data = new java.util.HashMap[String, String]()
    values.foreach { case (k, v) => data.put(k, v) }
    secret.setStringData(data)
    // fabric8 6.x replaced createOrReplace with createOr(r => r.update())
    // for explicit conflict semantics. The first call creates; subsequent
    // calls update the existing object's stringData in place.
    writeSecret(secret)

  def isAlive(nodeId: String): Boolean =
    Option(client.pods.inNamespace(namespace).withName(nodeId).get()).exists(readPodReady)

  /** Every pod runs the node image's qod-node, which serves the exchange beside quack. */
  override def exchangePort(node: RunningNode): Option[Int] = Some(ExchangePort.of(node.port))

  /** One labeled pod-list per pool per reconcile pass (never a per-node GET storm). Terminating
    * pods don't count as live. Fails OPEN (None) on any apiserver error: reconcile must not prune
    * or respawn a whole pool because of a transient list failure.
    */
  override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] = livePods(key, isOurs)

  override def liveNodeIdsOfAllReleases(key: PoolKey): IO[Option[Set[String]]] =
    livePods(key, _ => true)

  private def livePods(key: PoolKey, listed: Pod => Boolean): IO[Option[Set[String]]] = IO.blocking {
    try
      val items = client.pods
        .inNamespace(namespace)
        .withLabel(labelKey, labelValue)
        .withLabels(poolLabels(key))
        .list()
        .getItems
        .asScala
        .toList
      Some(
        items
          .filterNot(p => Option(p.getMetadata.getDeletionTimestamp).exists(_.nonEmpty))
          .filter(listed)
          .map(_.getMetadata.getName)
          .toSet
      )
    catch
      case e: Throwable =>
        logger.warn(s"liveNodeIds($key) failed; keeping current view: ${e.getMessage}")
        None
  }

  /** Not a pod another release started: one with no protocol label is an earlier release's, whose
    * row every manager owns.
    */
  private def isOurs(pod: Pod): Boolean =
    Option(pod.getMetadata.getLabels)
      .flatMap(l => Option(l.get(KubernetesQuackBackend.NodeProtocolLabel)))
      .forall(label => nodeOwner.forall(_.toString == label))

  /** One labeled pod list for every pool ([[QuackBackend.liveListing]]), read as [[liveNodeIds]]
    * reads each pool's: the pods whose three pool labels are the pool's, terminating pods left out.
    * A pod never moves, so every node is where its row says. None on any apiserver error.
    */
  override def liveListing(): IO[Option[QuackBackend.LiveListing]] = IO.blocking {
    try
      val byPool = client.pods
        .inNamespace(namespace)
        .withLabel(labelKey, labelValue)
        .list()
        .getItems
        .asScala
        .toList
        .filterNot(p => Option(p.getMetadata.getDeletionTimestamp).exists(_.nonEmpty))
        .filter(isOurs)
        .groupMap { p =>
          val labels = Option(p.getMetadata.getLabels).map(_.asScala.toMap).getOrElse(Map.empty)
          KubernetesQuackBackend.PoolLabelKeys.map(labels.get)
        }(_.getMetadata.getName)
      Some(new QuackBackend.LiveListing:
        def live(key: PoolKey): Set[String] =
          val want = poolLabels(key).asScala
          byPool.getOrElse(KubernetesQuackBackend.PoolLabelKeys.map(want.get), Nil).toSet
        def atRecorded(node: RunningNode): Boolean = true)
    catch
      case e: Throwable =>
        logger.warn(s"liveListing() failed; each pool is listed on its own: ${e.getMessage}")
        None
  }

  def discoverExisting(): IO[List[RunningNode]] = IO.blocking {
    val pods = client.pods
      .inNamespace(namespace)
      .withLabel(labelKey, labelValue)
      .list()
      .getItems
      .asScala
      .toList
    pods.flatMap { p =>
      val labels = Option(p.getMetadata.getLabels)
        .map(_.asScala)
        .getOrElse(scala.collection.mutable.Map.empty)
      val nodeId = p.getMetadata.getName
      // Recover the bearer token from the per-pod Secret so a manager
      // restart doesn't wedge every Flight call to this pod on 401. Pods
      // without a matching Secret keep the empty token they had before;
      // a warn nudges the operator to scale/replace those pods.
      val recoveredToken =
        Option(client.secrets.inNamespace(namespace).withName(tokenSecretNameFor(nodeId)).get())
          .flatMap(s => readTokenFromSecret(s))
      recoveredToken match
        case Some(t) => tokens.put(nodeId, t)
        case None    => () // keep the existing in-memory entry if any, leave empty otherwise
      // Unlike the token there is no in-memory field to repopulate for the
      // object-store Secret -- its SQL only matters to the node's own DuckDB
      // boot sequence, not to calls the manager makes. Still, verify the ref
      // this pod's env points at is intact: a pod that references
      // `qod-store-$nodeId` but finds the Secret gone would fail to
      // reschedule (CreateContainerConfigError) on its next restart, so warn
      // the operator now instead of at that later, harder-to-diagnose crash.
      if podReferencesObjectStoreSecret(p) then
        val secretExists =
          Option(
            client.secrets.inNamespace(namespace).withName(objectStoreSecretNameFor(nodeId)).get()
          ).isDefined
        if !secretExists then
          logger.warn(
            s"pod $nodeId references object-store Secret ${objectStoreSecretNameFor(nodeId)}" +
              " which no longer exists; it will fail to reschedule until the node is respawned"
          )
      // Same reasoning for the per-pool node-env Secret: a pod whose env references
      // `qod-nodeenv-...` but finds the Secret gone fails to reschedule with
      // CreateContainerConfigError, so surface it now. Nothing is recovered into manager memory
      // here -- `pgPassword` / `encryptionKey` only matter to the node's own DuckDB boot, the
      // manager never reads them back from the pod -- so a pod from an earlier manager carrying
      // them as plain env is adopted exactly as before, just left un-healed (see the UPGRADE NOTE
      // on the class).
      nodeEnvSecretRefOf(p).foreach { secretName =>
        val secretExists =
          Option(client.secrets.inNamespace(namespace).withName(secretName).get()).isDefined
        if !secretExists then
          logger.warn(
            s"pod $nodeId references node-env Secret $secretName which no longer exists;" +
              " it will fail to reschedule until the node is respawned"
          )
      }
      for
        tenant   <- labels.get("quack-tenant")
        tenantDb <- labels.get("quack-tenant-db")
        pool     <- labels.get("quack-pool")
        roleS    <- labels.get("quack-role")
        role     <- Role.parse(roleS).toOption
      yield RunningNode(
        nodeId = nodeId,
        poolKey = PoolKey(
          PoolLabelValue.decode(tenant),
          PoolLabelValue.decode(tenantDb),
          PoolLabelValue.decode(pool)
        ),
        role = role,
        host = s"$nodeId.$namespace.svc.cluster.local",
        port = quackPort,
        token = tokens.getOrElse(nodeId, ""),
        pid = None,
        podName = Some(nodeId),
        startedAt = RunningNode.startStamp(Instant.now()),
        maxConcurrent = labels.get("quack-max-concurrent").flatMap(_.toIntOption).getOrElse(0)
      )
    }
  }

  /** Decode the bearer token from the per-pod Secret. The Secret stores `stringData` on write but
    * the K8s API materialises it back as base64-encoded `data` on read; tolerate both shapes
    * because fabric8's mock server keeps `stringData` populated.
    */
  private def readTokenFromSecret(s: Secret): Option[String] =
    readSecretValue(s, KubernetesQuackBackend.TokenSecretKey).filter(_.nonEmpty)

  private def readSecretValue(s: Secret, key: String): Option[String] =
    Option(s.getStringData)
      .map(_.asScala.toMap)
      .flatMap(_.get(key))
      .orElse {
        Option(s.getData)
          .map(_.asScala.toMap)
          .flatMap(_.get(key))
          .map { b64 =>
            new String(
              java.util.Base64.getDecoder.decode(b64),
              java.nio.charset.StandardCharsets.UTF_8
            )
          }
      }

  /** True when the pod's `quack` container has an `objectStoreSql` env entry (always Secret-backed
    * -- [[buildPod]] never inlines it), i.e. this node was spawned with per-db object-store
    * credentials.
    */
  private def podReferencesObjectStoreSecret(p: Pod): Boolean =
    Option(p.getSpec)
      .flatMap(ps => Option(ps.getContainers))
      .exists(_.asScala.exists { c =>
        Option(c.getEnv).exists(_.asScala.exists(_.getName == "objectStoreSql"))
      }) || projectedSecretNames(p).exists(_.startsWith("qod-store-"))

  /** Names of the Secrets the pod's projected volumes draw from (the `qod-node-secrets` shape). */
  private def projectedSecretNames(p: Pod): List[String] =
    Option(p.getSpec)
      .flatMap(ps => Option(ps.getVolumes))
      .map(_.asScala.toList)
      .getOrElse(Nil)
      .flatMap(v => Option(v.getProjected).flatMap(pr => Option(pr.getSources)))
      .flatMap(_.asScala.toList)
      .flatMap(src => Option(src.getSecret).map(_.getName))

  /** Every Secret the pod reads: by its volumes, projected or plain, and by its containers' env,
    * the shape pods of earlier releases carry.
    */
  private def referencedSecretNames(p: Pod): List[String] =
    val spec  = Option(p.getSpec)
    val plain = spec
      .flatMap(ps => Option(ps.getVolumes))
      .map(_.asScala.toList)
      .getOrElse(Nil)
      .flatMap(v => Option(v.getSecret).flatMap(s => Option(s.getSecretName)))
    val containers = spec.toList.flatMap { ps =>
      Option(ps.getContainers).map(_.asScala.toList).getOrElse(Nil) ++
        Option(ps.getInitContainers).map(_.asScala.toList).getOrElse(Nil)
    }
    val byEnv =
      containers.flatMap(c => Option(c.getEnv).map(_.asScala.toList).getOrElse(Nil)).flatMap { e =>
        Option(e.getValueFrom).flatMap(vf => Option(vf.getSecretKeyRef)).map(_.getName)
      }
    val byEnvFrom =
      containers.flatMap(c => Option(c.getEnvFrom).map(_.asScala.toList).getOrElse(Nil)).flatMap {
        e => Option(e.getSecretRef).map(_.getName)
      }
    projectedSecretNames(p) ++ plain ++ byEnv ++ byEnvFrom

  /** The node-env Secret this pod's containers reference, if any. Read off the pod's own
    * `secretKeyRef`s rather than rebuilt from labels, so it reports what the running pod actually
    * points at. A pod spawned by an earlier manager (sensitive values inlined as plain env) has no
    * such ref and yields None.
    */
  private def nodeEnvSecretRefOf(p: Pod): Option[String] =
    Option(p.getSpec)
      .flatMap(ps => Option(ps.getContainers))
      .map(_.asScala.toList)
      .getOrElse(Nil)
      .flatMap(c => Option(c.getEnv).map(_.asScala.toList).getOrElse(Nil))
      .flatMap(e => Option(e.getValueFrom).flatMap(vf => Option(vf.getSecretKeyRef)))
      .map(_.getName)
      .concat(projectedSecretNames(p))
      .find(_.startsWith("qod-nodeenv-"))

  def cleanup(): IO[Unit] = IO.unit

end KubernetesQuackBackend

object KubernetesQuackBackend:

  /** The labels that name a pod's pool ([[KubernetesQuackBackend.poolLabels]]). */
  private val PoolLabelKeys: List[String] = List("quack-tenant", "quack-tenant-db", "quack-pool")

  /** The pod label the AKS workload identity webhook acts on. */
  val AzureWorkloadIdentityLabel: String = "azure.workload.identity/use"

  /** Prefix of the per-pool Secret holding the sensitive metastore values. */
  val NodeEnvSecretPrefix: String = "qod-nodeenv"

  /** Prefix of the per-pool Secret holding the pool's federation SQL and initSql. */
  val FederationSecretPrefix: String = "qod-fedsql"

  private[runtime] val PerPoolSecretPrefixes: List[String] =
    List(FederationSecretPrefix, NodeEnvSecretPrefix)

  /** The label naming the node protocol of the release that wrote a pod or a per-pool Secret. */
  val NodeProtocolLabel: String = "quack-node-protocol"

  /** A per-pool Secret's name: `<prefix>--<tenant>--<db>--<pool>`, and `--p<protocol>` after it
    * with a `nodeOwner`, so no release rewrites what another's pods read. The names as a node id
    * reads them ([[ai.starlake.quack.ondemand.PoolSupervisor.poolReading]]), so that two pools
    * share one no more than a node id. A pool whose first node id cannot read so takes that id's
    * hash instead.
    */
  private[ondemand] def perPoolSecretName(
      prefix: String,
      key: PoolKey,
      nodeOwner: Option[Int] = None
  ): String =
    val reading   = ai.starlake.quack.ondemand.PoolSupervisor.poolReading(key)
    val firstNode = ai.starlake.quack.ondemand.PoolSupervisor.nodeId(key, 1)
    val pool      =
      if firstNode == s"quack--$reading--1" then s"$prefix--$reading"
      else s"$prefix--${firstNode.stripSuffix("-1")}"
    pool + nodeOwner.fold("")(p => s"--p$p")

  /** A per-pool Secret's name as the releases before `--` composed it: a pod started by one reads
    * its Secret by this name for as long as it runs. Two pools can share such a name.
    */
  private[ondemand] def legacyPerPoolSecretName(prefix: String, key: PoolKey): String =
    val name = s"$prefix-${key.tenant}-${key.tenantDb}-${key.pool}".replace('_', '-')
    if name.endsWith("-") then s"${name}0.qod" else name

  /** Key inside the per-pool federation Secret holding the resolved SQL. Same string as the env var
    * name `buildPod` sets on the pod, so an operator who shells into the pod and runs
    * `env | grep extraSetupSql` sees a familiar value -- the kubelet-injected env mirrors the
    * Secret's keyed payload.
    */
  val FederationSecretKey: String = "extraSetupSql"

  /** Key inside the per-pod token Secret holding the bearer string. Matches the env var name
    * `spawn-quack-node.sh` expects.
    */
  val TokenSecretKey: String = "QOD_NODE_TOKEN"

  /** Key inside the per-pod token Secret holding the node's key (NodeSecretFiles.AuthzKey). */
  val AuthzKeySecretKey: String = "authzKey"

  /** Key inside the per-pod token Secret holding the init marker nonce
    * (NodeSecretFiles.InitNonceKey).
    */
  val InitNonceSecretKey: String = "initNonce"

  /** Key inside the per-pod object-store Secret holding the scoped `CREATE SECRET` SQL. Same string
    * as the env var name `buildPod` sets on the pod (matches the `objectStoreSql` env var
    * `scripts/spawn-quack-node.sh` reads), mirroring [[FederationSecretKey]] / [[TokenSecretKey]].
    */
  val ObjectStoreSecretKey: String = "objectStoreSql"

  /** Name of the projected Secret volume carrying the node's sensitive values as files. */
  val SecretsVolumeName: String = "qod-node-secrets"

  /** Where that volume is mounted; the pod's `QOD_SECRETS_DIR`. */
  val SecretsMountPath: String = "/var/run/qod-secrets"

  /** File mode of the projected files: 0400 (owner read-only), as a decimal Integer for the API. */
  val SecretsFileMode: Int = Integer.parseInt("400", 8)

  /** Object-store env vars of the manager the node pods receive: the settings as pod env, the
    * credentials as files of the node-env Secret. Mirrors what `LocalQuackBackend` gets for free
    * through `ProcessBuilder` env inheritance. Built from the [[NodeSecretFiles]] lists, which the
    * fleet assignment uses too, so the backends cannot drift.
    */
  val cloudCredEnvVars: Seq[String] =
    NodeSecretFiles.CloudSettingKeys ++ NodeSecretFiles.CloudCredKeys

  /** Public CA bundle carried beside the node's token. It is not a startup secret: libpq must be
    * able to reopen it for the lifetime of the pod, so it remains on the read-only volume.
    */
  val PgRootCertSecretKey: String = "postgres-root-ca.pem"
  val PgRootCertMountPath: String = s"$SecretsMountPath/$PgRootCertSecretKey"

  /** (volume name, mount path) pairs for the emptyDir scratch volumes every node pod carries.
    * `readOnlyRootFilesystem` on the quack container's default security posture means DuckDB's own
    * temp directory and any incidental `/tmp` usage need a writable volume mounted in.
    */
  val emptyDirVolumes: Seq[(String, String)] = Seq(
    "tmp"        -> "/tmp",
    "duckdb-tmp" -> "/duckdb-tmp"
  )
