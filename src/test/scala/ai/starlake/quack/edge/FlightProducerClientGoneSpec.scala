package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.implicits.global
import com.google.protobuf.{Any => ProtoAny, ByteString}
import org.apache.arrow.flight.*
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.RootAllocator
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.collection.concurrent.TrieMap

/** A FlightSQL client that goes away while its statement runs on a node: over a real Flight server
  * with the edge's executor setup, the real producer and router, and a node client that blocks like
  * a node computing inside PREPARE, or like one that answers and then produces no first batch. A
  * read's node call is interrupted within a second, its node slot is released and its entry leaves
  * the active statements; a write's node call is not interrupted.
  */
class FlightProducerClientGoneSpec extends AnyFlatSpec with Matchers:

  private val poolKey = PoolKey("acme", "acme_default", "sales")
  private val Unset   = -1L

  private final class Edge:
    val allocator     = new RootAllocator()
    val interruptedAt = new AtomicLong(Unset)
    val entered       = new CountDownLatch(1)
    val writeDone     = new CountDownLatch(1)
    val inserting     = new CountDownLatch(1)
    val connId        = s"conn-${java.util.UUID.randomUUID()}"
    val stallWake     = new java.util.concurrent.atomic.AtomicBoolean(false)
    val stallProbe    = new java.util.concurrent.atomic.AtomicBoolean(false)

    private val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) =
        if stallWake.get then
          IO(entered.countDown()) *> IO
            .never[RunningNode]
            .onCancel(
              IO(interruptedAt.set(System.nanoTime()))
            )
        else started(s)
      private def started(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          24500 + n.size,
          "tok",
          Some(1L),
          None,
          Instant.EPOCH,
          maxConcurrent = s.maxConcurrent
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())

    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()

    /** A node's answer that has no first batch: its read blocks until the node is asked to
      * interrupt the statement, then ends with the node's error.
      */
    private final class BlockedAnswer
        extends org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator)
        with CommitOnClose
        with InterruptsNode:
      private val interrupted              = new CountDownLatch(1)
      def disarm(): Unit                   = ()
      override def committedAtEnd: Boolean = false
      def interruptNode(): Unit = { interruptedAt.set(System.nanoTime()); interrupted.countDown() }
      override def loadNextBatch(): Boolean =
        entered.countDown()
        interrupted.await()
        throw new RuntimeException("INTERRUPT Error: Interrupted!")
      override def bytesRead(): Long                                                 = 0L
      override protected def closeReadSource(): Unit                                 = ()
      override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
        TestArrow.oneRowReader().getVectorSchemaRoot.getSchema

    /** `blockedInPrepare`: the node call itself never answers, as a statement computing inside
      * PREPARE; it ends only when its fiber is cancelled, which is what interrupts the statement on
      * a real node.
      */
    private val nodeClient = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[DeferredSource[IO, Unit]]
      ) =
        if sql.contains("INSERT") then
          IO(inserting.countDown()) *>
            IO.sleep(scala.concurrent.duration.DurationInt(1500).millis) *>
            IO { writeDone.countDown(); TestArrow.okResponse() }
        else if sql.contains("SELECT 1") then IO.pure(TestArrow.okResponse())
        else if sql.contains("_qod_probe") && stallProbe.get then
          IO(entered.countDown()) *> IO
            .never[QuackResponse]
            .onCancel(
              IO(interruptedAt.set(System.nanoTime()))
            )
        else if sql.contains("_qod_probe") then IO.pure(TestArrow.okResponse())
        else if sql.contains("blocked_answer") then
          IO.pure(QuackResponse.Ok(new BlockedAnswer, 1L, () => ()))
        else
          IO(entered.countDown()) *> IO
            .never[QuackResponse]
            .onCancel(
              IO(interruptedAt.set(System.nanoTime()))
            )

    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(
        nodeClient,
        tracker,
        ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
      ),
      metadataFilterRewriter = new ai.starlake.quack.edge.meta.MetadataFilterRewriter(true),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    private val producer = new FlightProducerImpl(router, preparedIdleTtlSec = 3600L)
    private val peer     = s"peer-${java.util.UUID.randomUUID()}"
    ConnectionContext.bind(
      peer,
      poolKey,
      connId,
      "alice",
      grants = None,
      pat = None,
      workloadMappingId = None
    )

    private val pool = FlightEdgeServer.boundedExecutor(16, () => "client-gone")
    private val tune: java.util.function.Consumer[io.grpc.netty.NettyServerBuilder] =
      nb => nb.callExecutor(FlightEdgeServer.clientAddressExecutor(pool))
    private val authenticator = new CallHeaderAuthenticator:
      override def authenticate(headers: CallHeaders): CallHeaderAuthenticator.AuthResult =
        new CallHeaderAuthenticator.AuthResult:
          override def getPeerIdentity(): String                            = peer
          override def appendToOutgoingHeaders(outgoing: CallHeaders): Unit = ()
    private val server = FlightServer
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
      .headerAuthenticator(authenticator)
      .executor(pool)
      .transportHint("grpc.builderConsumer", tune)
      .build()
    server.start()
    val relay  = new FlightRelay(server.getPort)
    val client = FlightClient
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", relay.port))
      .build()

    def statementTicket(sql: String): Ticket =
      val ticket = FlightSql.TicketStatementQuery
        .newBuilder()
        .setStatementHandle(ByteString.copyFromUtf8(sql))
        .build()
      new Ticket(ProtoAny.pack(ticket).toByteArray)

    def preparedTicket(sql: String): Ticket =
      val prepared = new FlightSqlClient(client).prepare(sql)
      prepared.execute().getEndpoints.get(0).getTicket

    def close(): Unit =
      try relay.drop(reset = false)
      catch case _: Throwable => ()
      try client.close()
      catch case _: Throwable => ()
      try server.shutdown()
      catch case _: Throwable => ()
      server.awaitTermination(5, TimeUnit.SECONDS)
      pool.shutdownNow()
      allocator.close()

  private val Read          = "SELECT count(*) FROM range(1000000) a(x), range(1000000) b(y)"
  private val BlockedAnswer = "SELECT count(*) FROM range(1000000) blocked_answer(x)"

  private def startReading(edge: Edge, ticket: Ticket): FlightStream =
    val stream = edge.client.getStream(ticket)
    val reader = new Thread(
      new Runnable:
        def run(): Unit =
          try
            stream.next()
            ()
          catch case _: Throwable => ()
    )
    reader.setDaemon(true)
    reader.start()
    stream

  private def interruptedWithin(edge: Edge, abortAt: Long): Long =
    val deadline = System.nanoTime() + 5000000000L
    while edge.interruptedAt.get == Unset && System.nanoTime() < deadline do Thread.sleep(20)
    edge.interruptedAt.get should not be Unset
    (edge.interruptedAt.get - abortAt) / 1000000L

  private def releasedWithin(edge: Edge, bound: Long): Unit =
    val deadline = System.nanoTime() + bound * 1000000L
    def released =
      edge.tracker.snapshotAll.values.forall(_.inFlight == 0) && edge.router.registry.list().isEmpty
    while !released && System.nanoTime() < deadline do Thread.sleep(20)
    edge.tracker.snapshotAll.values.map(_.inFlight).sum shouldBe 0
    edge.router.registry.list() shouldBe Nil

  "the FlightSQL edge" should "interrupt a read that blocks in PREPARE when its client cancels the stream" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.router.registry.list().map(_.sql) shouldBe List(Read)
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that blocks in PREPARE when its client's connection is reset" in:
    val edge = new Edge
    try
      startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = true)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that blocks in PREPARE when its client's connection is closed" in:
    val edge = new Edge
    try
      startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = false)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt an executed prepared read when its client cancels" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.preparedTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that the node answered but gave no first batch when its client cancels" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket(BlockedAnswer))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "not interrupt a write when its client cancels the stream" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket("INSERT INTO t VALUES (1)"))
      edge.inserting.await(10, TimeUnit.SECONDS) shouldBe true
      stream.cancel("abort", null)
      edge.writeDone.await(5, TimeUnit.SECONDS) shouldBe true
    finally edge.close()

  it should "stop waiting for a suspended pool to wake when its client cancels the stream" in:
    val edge = new Edge
    try
      edge.sup.suspendPool(poolKey, "rest").unsafeRunSync()
      edge.stallWake.set(true)
      val stream = startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
    finally edge.close()

  it should "interrupt the probe of a Prepare that blocks when its client's connection is closed" in:
    val edge = new Edge
    try
      edge.stallProbe.set(true)
      val preparing = new Thread(
        new Runnable:
          def run(): Unit =
            try new FlightSqlClient(edge.client).prepare(Read)
            catch case _: Throwable => ()
      )
      preparing.setDaemon(true)
      preparing.start()
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = false)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()
