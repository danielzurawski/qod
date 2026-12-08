package ai.starlake.quack.docs

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.{ByteBuffer, ByteOrder}
import java.nio.file.{Files, Path, Paths}
import java.security.MessageDigest
import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*
import scala.sys.process.*

/** Drives the release gates on synthetic trees: the per-binary build-marker checks
  * (scripts/release/quackwire-build-info.sh, scripts/release/qod-node-build-info.sh), the glibc
  * floor and the macOS deployment target (scripts/release/glibc-floor.sh, macos-floor.sh),
  * `verify_quackwire_binaries` / `verify_qod_node_binaries` built on them, and the release-pin
  * guard (scripts/release/check-release-pins.sh). libquackwire's VERSION stamp vouches for the
  * whole binary set, so a stale binary with a correct sidecar passed the old gate; these pin that
  * it no longer does. qod-node's binaries are CI's and untracked: stage-qod-node-binaries.sh places
  * a run's after the same checks, and scripts/dev/fetch-qod-node-binaries.sh picks the run. The
  * macOS stand-ins of libquackwire's cases are minimal Mach-O files that otool and vtool read; the
  * cases that need those tools cancel off macOS, where the check skips.
  */
class ReleaseGateScriptsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private var tempDir: Path = uninitialized

  override def beforeEach(): Unit =
    tempDir = Files.createTempDirectory("release-gate-scripts-spec")

  override def afterEach(): Unit =
    Files.walk(tempDir).iterator().asScala.toSeq.sortBy(_.toString.length).reverse.foreach {
      Files.deleteIfExists
    }

  private val Pin = "2.0.0-974927a394b1-1"

  private def marker(
      protocol: String = "3",
      duckdb: String = "v2.0.0-alpha46057",
      quack: String = "974927a394b188755284682b73398ed50e86316c"
  ): String =
    s"quackwire-build-info:protocol=$protocol;duckdb=$duckdb;duckdb_source=b15358c371;quack=$quack"

  /** A stand-in binary: `head`, then the marker and the glibc version names surrounded by
    * NUL-padded junk, as in .rodata and .dynstr.
    */
  private def fakeBinary(
      path: Path,
      marker: Option[String],
      glibc: Seq[String] = Nil,
      head: Array[Byte] = Array.emptyByteArray
  ): Path =
    Files.createDirectories(path.getParent)
    val junk  = Array.fill[Byte](64)(0x7f) ++ Array.fill[Byte](8)(0)
    val names = glibc.flatMap(g => g.getBytes("US-ASCII").toSeq :+ 0.toByte).toArray
    Files.write(
      path,
      head ++ junk ++ marker.fold(Array.emptyByteArray)(_.getBytes("US-ASCII")) ++ junk ++ names
    )

  /** The start of a 64-bit Mach-O file holding one load command, LC_BUILD_VERSION for macOS with
    * `minos` (major, minor): what qod_node_macos_floor_check reads.
    */
  private def nodeMachO(minos: (Int, Int)): Array[Byte] =
    val b = java.nio.ByteBuffer.allocate(32 + 24).order(java.nio.ByteOrder.LITTLE_ENDIAN)
    // magic, cputype (arm64), cpusubtype, filetype (executable), ncmds, sizeofcmds, flags, reserved
    b.putInt(0xfeedfacf)
      .putInt(0x0100000c)
      .putInt(0)
      .putInt(2)
      .putInt(1)
      .putInt(24)
      .putInt(0)
      .putInt(0)
    // cmd (LC_BUILD_VERSION), cmdsize, platform (macOS), minos, sdk, ntools
    b.putInt(0x32)
      .putInt(24)
      .putInt(1)
      .putInt((minos._1 << 16) | (minos._2 << 8))
      .putInt(0)
      .putInt(0)
    b.array()

  // ---- Mach-O stand-ins -----------------------------------------------------------------------

  /** The deployment target the synthetic trees' native/cmake/macos-deployment-target.cmake names.
    */
  private val MacTarget = "12.0"

  private val Arm64  = 0x0100000c
  private val X86_64 = 0x01000007

  private val isMac = scala.util.Properties.isMac

  private def assumeMac(): Unit =
    assume(isMac, "otool and vtool, which read Mach-O load commands, are macOS tools")

  /** One thin 64-bit Mach-O: the header, one LC_BUILD_VERSION for macOS naming `minos`, then `tail`
    * (a build marker, as in .rodata). Enough for otool -l and vtool -show-build.
    */
  private def machO(
      cpu: Int,
      minos: String,
      tail: Array[Byte] = Array.emptyByteArray
  ): Array[Byte] =
    val parts   = minos.split('.').map(_.toInt)
    val version = (parts(0) << 16) | (parts(1) << 8)
    val b       = ByteBuffer.allocate(56).order(ByteOrder.LITTLE_ENDIAN)
    // mach_header_64: magic, cputype, cpusubtype (ALL), MH_DYLIB, one command of 24 bytes.
    b.putInt(0xfeedfacfL.toInt).putInt(cpu).putInt(if cpu == X86_64 then 3 else 0).putInt(6)
    b.putInt(1).putInt(24).putInt(0).putInt(0)
    // build_version_command: LC_BUILD_VERSION, PLATFORM_MACOS, minos, sdk, no tools.
    b.putInt(0x32).putInt(24).putInt(1).putInt(version).putInt(version).putInt(0)
    b.array() ++ tail

  /** A universal file holding `slices`, each at a 4 KiB boundary as lipo lays them out. */
  private def fatMachO(slices: Seq[(Int, String)]): Array[Byte] =
    val bodies = slices.map((cpu, minos) => cpu -> machO(cpu, minos))
    val header = ByteBuffer.allocate(8 + 20 * bodies.size).order(ByteOrder.BIG_ENDIAN)
    header.putInt(0xcafebabeL.toInt).putInt(bodies.size)
    bodies.zipWithIndex.foreach { case ((cpu, body), i) =>
      header.putInt(cpu).putInt(if cpu == X86_64 then 3 else 0).putInt(4096 * (i + 1))
      header.putInt(body.length).putInt(12)
    }
    val out = Array.fill[Byte](4096 * (bodies.size + 1))(0)
    System.arraycopy(header.array(), 0, out, 0, header.array().length)
    bodies.zipWithIndex.foreach { case ((_, body), i) =>
      System.arraycopy(body, 0, out, 4096 * (i + 1), body.length)
    }
    out

  /** A macOS stand-in for `plat`: within the target unless `tooNew`, the x86_64 one below it. */
  private def fakeMacBinary(
      path: Path,
      plat: String,
      marker: Option[String],
      tooNew: Boolean
  ): Path =
    Files.createDirectories(path.getParent)
    val cpu   = if plat.endsWith("x86_64") then X86_64 else Arm64
    val minos = if tooNew then "13.0" else if cpu == X86_64 then "11.0" else MacTarget
    Files.write(path, machO(cpu, minos, marker.fold(Array.emptyByteArray)(_.getBytes("US-ASCII"))))

  /** Copies the gate scripts into `root` and names [[MacTarget]] as the deployment target. */
  private def gateScripts(root: Path): Unit =
    Files.createDirectories(root.resolve("scripts/release"))
    Seq(
      "release-lib.sh",
      "quackwire-build-info.sh",
      "qod-node-build-info.sh",
      "glibc-floor.sh",
      "macos-floor.sh"
    ).foreach { f =>
      Files.copy(Paths.get(s"scripts/release/$f"), root.resolve(s"scripts/release/$f"))
    }
    Files.createDirectories(root.resolve("native/cmake"))
    Files.writeString(
      root.resolve("native/cmake/macos-deployment-target.cmake"),
      s"""set(QOD_MACOS_DEPLOYMENT_TARGET "$MacTarget")\n"""
    )

  /** What a Linux stand-in names: within the floor unless the test says otherwise. */
  private def linuxGlibc(plat: String, tooNew: Set[String]): Seq[String] =
    if !plat.startsWith("linux-") then Nil
    else if tooNew(plat) then Seq("GLIBC_2.2.5", "GLIBC_2.34")
    else Seq("GLIBC_2.2.5", "GLIBC_2.17")

  private def sha256(path: Path): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(Files.readAllBytes(path))
      .map("%02x".format(_))
      .mkString

  /** Runs `script` with bash in `cwd`; returns (exit code, stdout + stderr). */
  private def bash(cwd: Path, script: String): (Int, String) =
    val out  = new StringBuilder
    val sink = ProcessLogger(l => out.append(l).append('\n'), l => out.append(l).append('\n'))
    val code = Process(Seq("bash", "-c", script), cwd.toFile).!(sink)
    (code, out.toString)

  private val buildInfoScript = Paths.get("scripts/release/quackwire-build-info.sh").toAbsolutePath

  private def checkMarker(file: Path, pin: String = Pin): (Int, String) =
    bash(tempDir, s"""source "$buildInfoScript" && quackwire_check_build_marker "$file" "$pin"""")

  "quackwire_check_build_marker" should "accept a binary whose marker matches the pin" in {
    val f = fakeBinary(tempDir.resolve("ok.so"), Some(marker()))
    checkMarker(f)._1 shouldBe 0
  }

  it should "refuse a binary with no marker as a pre-marker (stale) build" in {
    val (code, out) = checkMarker(fakeBinary(tempDir.resolve("old.so"), None))
    code shouldBe 1
    out should include("predates build markers")
  }

  it should "refuse a binary built against another DuckDB release" in {
    val (code, out) =
      checkMarker(fakeBinary(tempDir.resolve("a.so"), Some(marker(duckdb = "v1.5.6"))))
    code shouldBe 1
    out should include("DuckDB 'v1.5.6'")
  }

  it should "refuse a binary built from another duckdb-quack commit" in {
    val f           = fakeBinary(tempDir.resolve("b.so"), Some(marker(quack = "7e80f7ffcc98d0b3")))
    val (code, out) = checkMarker(f)
    code shouldBe 1
    out should include("duckdb-quack '7e80f7ffcc98'")
  }

  it should "refuse another Quack protocol generation" in {
    val (code, out) = checkMarker(fakeBinary(tempDir.resolve("c.so"), Some(marker(protocol = "1"))))
    code shouldBe 1
    out should include("Quack protocol '1'")
  }

  /** A checkout holding just what `verify_quackwire_binaries` reads, every sidecar correct. */
  private def releaseTree(
      stale: Set[String],
      tooNew: Set[String] = Set.empty,
      macTooNew: Set[String] = Set.empty
  ): Path =
    val root = tempDir.resolve("tree")
    gateScripts(root)
    Files.writeString(root.resolve("build.sbt"), s"""val libquackwireVersion = "$Pin"\n""")
    val bins = root.resolve("libquackwire/binaries")
    Seq(
      "linux-x86_64/libquackwire.so",
      "linux-aarch64/libquackwire.so",
      "osx-aarch64/libquackwire.dylib",
      "windows-x86_64/quackwire.dll"
    ).foreach { rel =>
      val plat   = rel.takeWhile(_ != '/')
      val marked = if stale(plat) then None else Some(marker())
      val bin    =
        if plat.startsWith("osx-") then
          fakeMacBinary(bins.resolve(rel), plat, marked, macTooNew(plat))
        else fakeBinary(bins.resolve(rel), marked, linuxGlibc(plat, tooNew))
      Files.writeString(bins.resolve(s"$rel.sha256"), sha256(bin) + "\n")
    }
    Files.writeString(bins.resolve("VERSION"), Pin + "\n")
    root

  private def verify(root: Path): (Int, String) =
    bash(root, "source scripts/release/release-lib.sh && verify_quackwire_binaries")

  "verify_quackwire_binaries" should "pass a binary set whose every marker matches the pin" in {
    val (code, out) = verify(releaseTree(stale = Set.empty))
    withClue(out)(code shouldBe 0)
    out should include(s"phase 1 OK: vendored libquackwire binaries match $Pin")
  }

  it should "refuse a stale binary even when VERSION and its sidecar agree" in {
    val (code, out) = verify(releaseTree(stale = Set("linux-x86_64")))
    code shouldBe 1
    out should include("linux-x86_64/libquackwire.so has no quackwire-build-info marker")
  }

  it should "refuse a stale Windows dll too" in {
    val (code, out) = verify(releaseTree(stale = Set("windows-x86_64")))
    code shouldBe 1
    out should include("windows-x86_64/quackwire.dll")
  }

  it should "refuse a Linux library needing a glibc past the floor" in {
    val (code, out) = verify(releaseTree(stale = Set.empty, tooNew = Set("linux-aarch64")))
    code shouldBe 1
    out should include("linux-aarch64/libquackwire.so needs glibc 2.34")
  }

  it should "refuse a macOS library needing a macOS past the deployment target" in {
    assumeMac()
    val (code, out) = verify(releaseTree(stale = Set.empty, macTooNew = Set("osx-aarch64")))
    code shouldBe 1
    out should include(s"osx-aarch64/libquackwire.dylib needs macOS 13.0; the limit is $MacTarget")
  }

  // ---- the glibc floor ---------------------------------------------------------------------

  private def checkFloor(names: String*): (Int, String) =
    val f = fakeBinary(tempDir.resolve("elf"), None, names)
    bash(
      Paths.get(".").toAbsolutePath,
      s"source scripts/release/glibc-floor.sh && glibc_floor_check '$f'"
    )

  "glibc_floor_check" should "compare versions numerically, 2.9 being older than 2.28" in {
    checkFloor("GLIBC_2.9", "GLIBC_2.2.5", "GLIBC_2.28")._1 shouldBe 0
  }

  it should "refuse the first version past the floor" in {
    val (code, out) = checkFloor("GLIBC_2.9", "GLIBC_2.29")
    code shouldBe 1
    out should include("needs glibc 2.29; the limit is 2.28")
  }

  it should "not read GLIBC_PRIVATE as a version" in {
    checkFloor("GLIBC_PRIVATE", "GLIBC_2.17")._1 shouldBe 0
  }

  it should "refuse a file naming no glibc at all rather than pass it" in {
    val (code, out) = checkFloor()
    code shouldBe 1
    out should include("names no glibc version")
  }

  // ---- the macOS deployment target -----------------------------------------------------------

  /** Runs macos_floor_check on a file holding `bytes`, in a tree whose target is [[MacTarget]],
    * after `before` (shell text run once the script is sourced).
    */
  private def checkMac(bytes: Array[Byte], before: String = ""): (Int, String) =
    val root = Files.createTempDirectory(tempDir, "mac")
    gateScripts(root)
    val f = Files.write(root.resolve("native.dylib"), bytes)
    bash(root, s"source scripts/release/macos-floor.sh && $before macos_floor_check '$f'")

  "macos_floor_check" should "pass a binary whose minimum macOS is the target" in {
    assumeMac()
    val (code, out) = checkMac(machO(Arm64, MacTarget))
    withClue(out)(code shouldBe 0)
    out shouldBe empty
  }

  it should "pass a binary whose minimum macOS is below the target" in {
    assumeMac()
    val (code, out) = checkMac(machO(X86_64, "11.0"))
    withClue(out)(code shouldBe 0)
  }

  it should "refuse an arm64 binary needing a macOS past the target" in {
    assumeMac()
    val (code, out) = checkMac(machO(Arm64, "26.0"))
    code shouldBe 1
    out should include(s"needs macOS 26.0; the limit is $MacTarget")
  }

  it should "refuse an x86_64 binary needing a macOS past the target" in {
    assumeMac()
    val (code, out) = checkMac(machO(X86_64, "12.1"))
    code shouldBe 1
    out should include(s"needs macOS 12.1; the limit is $MacTarget")
  }

  it should "read every slice of a universal binary" in {
    assumeMac()
    checkMac(fatMachO(Seq(X86_64 -> "11.0", Arm64 -> MacTarget)))._1 shouldBe 0
    val (code, out) = checkMac(fatMachO(Seq(X86_64 -> "11.0", Arm64 -> "14.0")))
    code shouldBe 1
    out should include(s"needs macOS 14.0; the limit is $MacTarget")
  }

  it should "refuse a file naming no macOS minimum rather than pass it" in {
    assumeMac()
    val (code, out) = checkMac("not a Mach-O file".getBytes("US-ASCII"))
    code shouldBe 1
    out should (include("names no macOS minimum version") or include("not a Mach-O binary"))
  }

  it should "skip with one line saying why on a host that is not macOS" in {
    // A function named uname stands in for a Linux host's; a second call says nothing more.
    val (code, out) =
      checkMac(machO(Arm64, "26.0"), "uname() { echo Linux; }; macos_floor_check x &&")
    withClue(out)(code shouldBe 0)
    out should include("macOS minimum version check skipped on this Linux host")
    out should include(s"to macOS $MacTarget")
    "skipped".r.findAllIn(out).size shouldBe 1
  }

  "the macOS deployment target" should "be written once, read by macos-floor.sh and set before project()" in {
    val file   = Files.readString(Paths.get("native/cmake/macos-deployment-target.cmake"))
    val target = """(?m)^set\(QOD_MACOS_DEPLOYMENT_TARGET "([0-9]+\.[0-9]+)"\)$""".r
      .findFirstMatchIn(file)
      .map(_.group(1))
    target shouldBe defined
    file should include("set(CMAKE_OSX_DEPLOYMENT_TARGET \"${QOD_MACOS_DEPLOYMENT_TARGET}\" CACHE")
    val (code, out) = bash(Paths.get(".").toAbsolutePath, "scripts/release/macos-floor.sh")
    withClue(out)(code shouldBe 0)
    out.trim shouldBe target.get
    Seq("native/qod-node/CMakeLists.txt", "native/quackwire/CMakeLists.txt").foreach { cml =>
      val text    = Files.readString(Paths.get(cml))
      val include =
        text.indexOf("include(${CMAKE_CURRENT_LIST_DIR}/../cmake/macos-deployment-target.cmake)")
      val project = """(?m)^project\(""".r.findFirstMatchIn(text).map(_.start)
      withClue(cml)(include should be >= 0)
      withClue(cml)(project.exists(include < _) shouldBe true)
    }
  }

  // ---- qod-node ----------------------------------------------------------------------------

  private def nodeMarker(
      protocol: String = "1",
      duckdb: String = "v2.0.0",
      source: String = "d54cbbe3df",
      exchange: String = "true"
  ) =
    s"qod-node-build-info:protocol=$protocol;duckdb=$duckdb;duckdb_source=$source;exchange=$exchange"

  /** A checkout holding what `verify_qod_node_binaries` reads: the pin (CMakeLists protocol,
    * Versions.duckdb) and, under `native/qod-node/binaries` unless `binaries` says otherwise, the
    * four binaries. Git tracks none, so there are no sidecars to keep.
    */
  private def nodeTree(
      markers: Map[String, Option[String]] = Map.empty,
      tooNew: Set[String] = Set.empty,
      binaries: String = "native/qod-node/binaries"
  ): Path =
    val root = releaseTree(stale = Set.empty)
    Files.createDirectories(root.resolve("native/qod-node"))
    Files.writeString(root.resolve("native/qod-node/CMakeLists.txt"), "set(QOD_NODE_PROTOCOL 1)\n")
    Files.createDirectories(root.resolve("project"))
    Files.writeString(
      root.resolve("project/Versions.scala"),
      "object Versions {\n  val duckdb         = \"2.0.0.0\"\n}\n"
    )
    nodeBinaries(
      root.resolve(binaries),
      markers,
      tooNew,
      (dir, plat) => dir.resolve(s"$plat/qod-node")
    )
    root

  private val NodePlatforms = Seq("linux-x86_64", "linux-aarch64", "osx-aarch64")

  /** Writes a stand-in binary per platform at `at(dir, platform)`, each with its marker; a macOS
    * one starts as a Mach-O file needing macOS 11.0, or 15.0 when `tooNew` names its platform.
    */
  private def nodeBinaries(
      dir: Path,
      markers: Map[String, Option[String]],
      tooNew: Set[String],
      at: (Path, String) => Path
  ): Unit =
    NodePlatforms.foreach { plat =>
      markers.getOrElse(plat, Some(nodeMarker())).foreach { m =>
        val head =
          if !plat.startsWith("osx-") then Array.emptyByteArray
          else nodeMachO(if tooNew(plat) then (15, 0) else (11, 0))
        fakeBinary(at(dir, plat), Some(m), linuxGlibc(plat, tooNew), head)
      }
    }

  private def verifyNodes(root: Path, args: String = ""): (Int, String) =
    bash(root, s"source scripts/release/release-lib.sh && verify_qod_node_binaries $args")

  "verify_qod_node_binaries" should "pass a full set on the pin, one DuckDB source for all" in {
    val (code, out) = verifyNodes(nodeTree())
    withClue(out)(code shouldBe 0)
    out should include(
      "qod-node binaries under native/qod-node/binaries match protocol=1;duckdb=v2.0.0;" +
        "duckdb_source=d54cbbe3df"
    )
  }

  it should "check the directory it is given" in {
    val (code, out) = verifyNodes(nodeTree(binaries = "elsewhere"), "elsewhere")
    withClue(out)(code shouldBe 0)
    out should include("qod-node binaries under elsewhere match")
  }

  it should "refuse a missing platform" in {
    val (code, out) = verifyNodes(nodeTree(markers = Map("osx-aarch64" -> None)))
    code shouldBe 1
    out should include("missing qod-node binaries under native/qod-node/binaries: osx-aarch64")
  }

  it should "refuse a Linux binary needing a glibc past the floor" in {
    val (code, out) = verifyNodes(nodeTree(tooNew = Set("linux-x86_64")))
    code shouldBe 1
    out should include("linux-x86_64/qod-node needs glibc 2.34")
  }

  it should "refuse a macOS binary needing a macOS past 11.0" in {
    val (code, out) = verifyNodes(nodeTree(tooNew = Set("osx-aarch64")))
    code shouldBe 1
    out should include("osx-aarch64/qod-node needs macOS 15.0; qod-node must run on macOS 11.0")
  }

  it should "refuse a macOS binary that names no macOS minimum" in {
    val root = nodeTree()
    fakeBinary(root.resolve("native/qod-node/binaries/osx-aarch64/qod-node"), Some(nodeMarker()))
    val (code, out) = verifyNodes(root)
    code shouldBe 1
    out should include("osx-aarch64/qod-node names no macOS minimum version")
  }

  it should "refuse a binary of another node protocol" in {
    val (code, out) =
      verifyNodes(nodeTree(markers = Map("linux-x86_64" -> Some(nodeMarker(protocol = "2")))))
    code shouldBe 1
    out should include("node protocol 2")
  }

  it should "refuse a binary of another DuckDB release" in {
    val (code, out) =
      verifyNodes(nodeTree(markers = Map("linux-aarch64" -> Some(nodeMarker(duckdb = "v1.5.6")))))
    code shouldBe 1
    out should include("DuckDB v1.5.6")
  }

  it should "refuse a binary that does not serve the exchange" in {
    val (code, out) =
      verifyNodes(nodeTree(markers = Map("osx-aarch64" -> Some(nodeMarker(exchange = "false")))))
    code shouldBe 1
    out should include("osx-aarch64/qod-node says exchange=false")
  }

  it should "refuse a marker without the exchange field" in {
    val (code, out) = verifyNodes(
      nodeTree(markers =
        Map(
          "linux-aarch64" -> Some(
            "qod-node-build-info:protocol=1;duckdb=v2.0.0;duckdb_source=d54cbbe3df"
          )
        )
      )
    )
    code shouldBe 1
    out should include("linux-aarch64/qod-node has no qod-node build marker")
  }

  it should "refuse a set built against different DuckDB sources" in {
    val (code, out) =
      verifyNodes(nodeTree(markers = Map("osx-aarch64" -> Some(nodeMarker(source = "0123abcd")))))
    code shouldBe 1
    out should include("different DuckDB sources")
  }

  // ---- stage-qod-node-binaries.sh ---------------------------------------------------------------

  /** A qod-node.yml run's artifacts as a download lays them out: `qod-node-<platform>/qod-node`. */
  private def artifacts(
      markers: Map[String, Option[String]] = Map.empty,
      tooNew: Set[String] = Set.empty
  ): Path =
    val dir = tempDir.resolve("artifacts")
    nodeBinaries(dir, markers, tooNew, (d, plat) => d.resolve(s"qod-node-$plat/qod-node"))
    dir

  /** A checkout with the stage script and no binary anywhere. */
  private def stageTree(): Path =
    val root = nodeTree(markers = NodePlatforms.map(_ -> None).toMap)
    Files.copy(
      Paths.get("scripts/release/stage-qod-node-binaries.sh"),
      root.resolve("scripts/release/stage-qod-node-binaries.sh")
    )
    // The fetch script runs it by path.
    root.resolve("scripts/release/stage-qod-node-binaries.sh").toFile.setExecutable(true)
    root

  private def stage(root: Path, dir: Path): (Int, String) =
    bash(root, s"""bash scripts/release/stage-qod-node-binaries.sh "$dir"""")

  private val StagedTrees = Seq("native/qod-node/binaries", "cli/src/qod_cli/qod-node")

  "stage-qod-node-binaries.sh" should "place a run's checked binaries, executable, in both trees" in {
    val root        = stageTree()
    val dir         = artifacts()
    val (code, out) = stage(root, dir)
    withClue(out)(code shouldBe 0)
    for tree <- StagedTrees; plat <- NodePlatforms do
      val placed = root.resolve(s"$tree/$plat/qod-node")
      withClue(placed)(Files.isExecutable(placed) shouldBe true)
      Files.readAllBytes(placed) shouldBe Files.readAllBytes(
        dir.resolve(s"qod-node-$plat/qod-node")
      )
  }

  it should "place nothing when one binary is missing" in {
    val root        = stageTree()
    val (code, out) = stage(root, artifacts(markers = Map("osx-aarch64" -> None)))
    code shouldBe 1
    out should (include("osx-aarch64") and include("nothing was placed"))
    StagedTrees.foreach(tree => Files.exists(root.resolve(tree)) shouldBe false)
  }

  it should "place nothing when one binary is not this checkout's" in {
    val root        = stageTree()
    val (code, out) =
      stage(root, artifacts(markers = Map("linux-x86_64" -> Some(nodeMarker(protocol = "2")))))
    code shouldBe 1
    out should (include("node protocol 2") and include("nothing was placed"))
    StagedTrees.foreach(tree => Files.exists(root.resolve(tree)) shouldBe false)
  }

  it should "place nothing when a Linux binary needs a glibc past the floor" in {
    val root        = stageTree()
    val (code, out) = stage(root, artifacts(tooNew = Set("linux-aarch64")))
    code shouldBe 1
    out should (include("linux-aarch64/qod-node needs glibc 2.34") and include(
      "nothing was placed"
    ))
    StagedTrees.foreach(tree => Files.exists(root.resolve(tree)) shouldBe false)
  }

  it should "place nothing when a macOS binary needs a macOS past 11.0" in {
    val root        = stageTree()
    val (code, out) = stage(root, artifacts(tooNew = Set("osx-aarch64")))
    code shouldBe 1
    out should (include("osx-aarch64/qod-node needs macOS 15.0") and include("nothing was placed"))
    StagedTrees.foreach(tree => Files.exists(root.resolve(tree)) shouldBe false)
  }

  // ---- scripts/dev/fetch-qod-node-binaries.sh ---------------------------------------------------

  /** The `paths` of one trigger of qod-node.yml. */
  private def workflowPaths(trigger: String): Seq[String] =
    Files
      .readAllLines(Paths.get(".github/workflows/qod-node.yml"))
      .asScala
      .toSeq
      .dropWhile(_ != s"  $trigger:")
      .drop(1)
      .takeWhile(_.startsWith("    "))
      .dropWhile(_.trim != "paths:")
      .drop(1)
      .takeWhile(_.trim.startsWith("- "))
      .map(_.trim.stripPrefix("- ").stripPrefix("'").stripSuffix("'"))

  "fetch-qod-node-binaries.sh" should "compare commits on exactly the paths qod-node.yml builds on" in {
    val inputs = Files
      .readString(Paths.get("scripts/dev/fetch-qod-node-binaries.sh"))
      .linesIterator
      .dropWhile(_ != "QOD_NODE_INPUTS=(")
      .drop(1)
      .takeWhile(_ != ")")
      .map(_.trim.stripPrefix("'").stripSuffix("'"))
      .toSeq
    inputs should not be empty
    workflowPaths("push") shouldBe inputs
    workflowPaths("pull_request") shouldBe inputs
  }

  private val Git =
    Seq("git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false")

  /** A clone with the scripts the fetch runs, one commit, and a stand-in `gh` (fake-gh.sh, on PATH
    * as `gh`) answering from files in the returned directory: `runs-<workflow>.json` (the runs as
    * gh's --json gives them, which the fake passes through the script's own --jq with jq),
    * `artifacts-<run id>` (one kept artifact name per line) and `download-<run id>/` (what
    * downloading the run yields). Cancelled without jq on PATH.
    */
  private def fetchClone(): (Path, Path) =
    assume(Process(Seq("bash", "-c", "command -v jq")).! == 0, "jq is not on PATH")
    val root = stageTree()
    Files.createDirectories(root.resolve("scripts/dev"))
    Files.copy(
      Paths.get("scripts/dev/fetch-qod-node-binaries.sh"),
      root.resolve("scripts/dev/fetch-qod-node-binaries.sh")
    )
    val answers = Files.createDirectories(tempDir.resolve("gh"))
    val bin     = Files.createDirectories(tempDir.resolve("gh-bin"))
    Files.copy(Paths.get("src/test/resources/release/fake-gh.sh"), bin.resolve("gh"))
    bin.resolve("gh").toFile.setExecutable(true)
    Process(Seq("git", "init", "-q"), root.toFile).!!
    Process(Git ++ Seq("add", "."), root.toFile).!!
    Process(Git ++ Seq("commit", "-q", "-m", "one"), root.toFile).!!
    (root, answers)

  /** Commits `text` as `file`; returns the new HEAD. */
  private def commit(root: Path, file: String, text: String): String =
    Files.createDirectories(root.resolve(file).getParent)
    Files.writeString(root.resolve(file), text)
    Process(Git ++ Seq("add", file), root.toFile).!!
    Process(Git ++ Seq("commit", "-q", "-m", file), root.toFile).!!
    headOf(root)

  private def headOf(root: Path): String =
    Process(Seq("git", "rev-parse", "HEAD"), root.toFile).!!.trim

  /** Run `id` of `sha` in `workflow`, triggered by `event`, kept with the artifacts of `kept` (all
    * four by default).
    */
  private def ciRun(
      answers: Path,
      workflow: String,
      id: Int,
      sha: String,
      createdAt: String,
      kept: Seq[String] = NodePlatforms,
      event: String = "push"
  ): Unit =
    val runs  = answers.resolve(s"runs-$workflow.json")
    val prior =
      if Files.exists(runs) then Files.readString(runs).trim.stripPrefix("[").stripSuffix("]")
      else ""
    val entry =
      s"""{"createdAt":"$createdAt","databaseId":$id,"headSha":"$sha","event":"$event"}"""
    Files.writeString(runs, "[" + (if prior.isEmpty then entry else s"$prior,$entry") + "]\n")
    Files.writeString(answers.resolve(s"artifacts-$id"), kept.map(p => s"qod-node-$p\n").mkString)
    nodeBinaries(
      answers.resolve(s"download-$id"),
      Map.empty,
      Set.empty,
      (d, plat) => d.resolve(s"qod-node-$plat/qod-node")
    )

  private def fetch(root: Path, answers: Path, ciRunId: Option[Int] = None): (Int, String) =
    val ghBin = tempDir.resolve("gh-bin")
    val named = ciRunId.fold("")(id => s"QOD_NODE_CI_RUN=$id ")
    bash(
      root,
      s"""${named}FAKE_GH_ANSWERS="$answers" PATH="$ghBin:$$PATH" bash scripts/dev/fetch-qod-node-binaries.sh"""
    )

  it should "take a kept run of HEAD before a newer one of an older commit" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    val head            = commit(root, "README.md", "not a qod-node input\n")
    ciRun(answers, "qod-node.yml", 21, older, "2026-12-02T10:00:00Z")
    ciRun(answers, "snapshot.yml", 22, head, "2026-12-01T10:00:00Z")
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 22")
    Files.isExecutable(root.resolve("native/qod-node/binaries/osx-aarch64/qod-node")) shouldBe true
    Files.isExecutable(root.resolve("cli/src/qod_cli/qod-node/linux-x86_64/qod-node")) shouldBe true
  }

  it should "take the newest kept run of a commit with HEAD's qod-node inputs" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    commit(root, "README.md", "not a qod-node input\n")
    ciRun(answers, "snapshot.yml", 31, older, "2026-12-01T10:00:00Z")
    ciRun(answers, "snapshot.yml", 32, older, "2026-12-02T10:00:00Z", kept = NodePlatforms.drop(1))
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 31")
  }

  // A pull_request run builds refs/pull/N/merge, not the commit it names, and a fork's runs the fork's
  // own workflow files: its binaries are never installed.
  it should "skip the pull_request and pull_request_target runs" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    val head            = commit(root, "README.md", "not a qod-node input\n")
    ciRun(answers, "qod-node.yml", 51, older, "2026-12-01T10:00:00Z")
    ciRun(answers, "qod-node.yml", 52, head, "2026-12-02T10:00:00Z", event = "pull_request")
    ciRun(answers, "snapshot.yml", 53, head, "2026-12-03T10:00:00Z", event = "pull_request_target")
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 51")
  }

  it should "refuse when only pull_request runs built HEAD" in {
    val (root, answers) = fetchClone()
    ciRun(answers, "qod-node.yml", 61, headOf(root), "2026-12-02T10:00:00Z", event = "pull_request")
    val (code, out) = fetch(root, answers)
    code shouldBe 1
    out should include("no kept CI run built qod-node for HEAD")
    Files.exists(root.resolve("native/qod-node/binaries")) shouldBe false
  }

  it should "take only push, workflow_dispatch and schedule runs, skipping a workflow_run one" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    val head            = commit(root, "README.md", "not a qod-node input\n")
    ciRun(answers, "qod-node.yml", 71, older, "2026-12-01T10:00:00Z", event = "schedule")
    ciRun(answers, "snapshot.yml", 72, head, "2026-12-02T10:00:00Z", event = "workflow_run")
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 71")
  }

  it should "take a QOD_NODE_CI_RUN run of an allowed event" in {
    val (root, answers) = fetchClone()
    ciRun(
      answers,
      "qod-node.yml",
      81,
      headOf(root),
      "2026-12-02T10:00:00Z",
      event = "workflow_dispatch"
    )
    val (code, out) = fetch(root, answers, Some(81))
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 81")
  }

  it should "refuse a QOD_NODE_CI_RUN naming a pull_request run" in {
    val (root, answers) = fetchClone()
    ciRun(answers, "qod-node.yml", 91, headOf(root), "2026-12-02T10:00:00Z", event = "pull_request")
    val (code, out) = fetch(root, answers, Some(91))
    code shouldBe 1
    out should include("QOD_NODE_CI_RUN=91 is a pull_request run")
    Files.exists(root.resolve("native/qod-node/binaries")) shouldBe false
  }

  // release.yml dispatched by hand builds the tag it is given (qod-node.yml called with `ref: <tag>`)
  // while its run names the dispatching ref's commit: only its tag pushes are taken.
  it should "skip a release.yml workflow_dispatch run" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    val head            = commit(root, "README.md", "not a qod-node input\n")
    ciRun(answers, "qod-node.yml", 101, older, "2026-12-01T10:00:00Z")
    ciRun(
      answers,
      "release.yml",
      102,
      head,
      "2026-12-02T10:00:00Z",
      event = "workflow_dispatch"
    )
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 101")
  }

  it should "take a release.yml tag push run" in {
    val (root, answers) = fetchClone()
    ciRun(answers, "release.yml", 111, headOf(root), "2026-12-02T10:00:00Z")
    val (code, out) = fetch(root, answers)
    withClue(out)(code shouldBe 0)
    out should include("downloading qod-node from CI run 111")
  }

  it should "refuse a QOD_NODE_CI_RUN naming a release.yml workflow_dispatch run" in {
    val (root, answers) = fetchClone()
    ciRun(
      answers,
      "release.yml",
      121,
      headOf(root),
      "2026-12-02T10:00:00Z",
      event = "workflow_dispatch"
    )
    val (code, out) = fetch(root, answers, Some(121))
    code shouldBe 1
    out should include("QOD_NODE_CI_RUN=121 is a workflow_dispatch run of release.yml")
    Files.exists(root.resolve("native/qod-node/binaries")) shouldBe false
  }

  it should "refuse, naming both ways out, when no run built HEAD's qod-node inputs" in {
    val (root, answers) = fetchClone()
    val older           = headOf(root)
    commit(root, "native/qod-node/src/node.cpp", "// a qod-node input changed\n")
    ciRun(answers, "snapshot.yml", 41, older, "2026-12-02T10:00:00Z")
    val (code, out) = fetch(root, answers)
    code shouldBe 1
    out should (include("gh workflow run qod-node.yml") and include("QOD_NODE_BIN"))
    Files.exists(root.resolve("native/qod-node/binaries")) shouldBe false
  }

  private val pinsScript = Paths.get("scripts/release/check-release-pins.sh").toAbsolutePath

  private def pinsTree(jdbc: String, buildSbt: String): Path =
    val root = Files.createDirectories(tempDir.resolve("pins"))
    Files.createDirectories(root.resolve("project"))
    Files.writeString(
      root.resolve("project/Versions.scala"),
      s"""object Versions {\n  val duckdb         = "2.0.0.0"\n  val duckdbJdbc     = $jdbc\n}\n"""
    )
    Files.writeString(root.resolve("build.sbt"), buildSbt)
    root

  private def checkPins(root: Path): (Int, String) = bash(root, s""""$pinsScript" "$root"""")

  "check-release-pins.sh" should "pass the release-day pins: the JDBC from Central, no mavenLocal" in {
    val root = pinsTree("duckdb", "// resolvers += Resolver.mavenLocal (removed on release day)\n")
    val (code, out) = checkPins(root)
    withClue(out)(code shouldBe 0)
  }

  it should "refuse a pre-release JDBC" in {
    val (code, out) = checkPins(pinsTree("\"2.0.0.0-pre-b15358c\"", ""))
    code shouldBe 1
    out should include("pre-release DuckDB JDBC")
  }

  it should "refuse a mavenLocal resolver" in {
    val (code, out) = checkPins(pinsTree("duckdb", "    resolvers += Resolver.mavenLocal,\n"))
    code shouldBe 1
    out should include("build.sbt:1 resolves from ~/.m2")
  }

  // Audit F26: the release-day list lived only in gitignored files; the red check now names the
  // tracked one, and that one covers what the check refuses.
  private val releaseDay = "scripts/release/RELEASE-DAY-DUCKDB-2.0.md"

  it should "name the tracked release-day checklist when it refuses" in {
    val (code, out) = checkPins(pinsTree("\"2.0.0.0-pre-b15358c\"", ""))
    code shouldBe 1
    out should include(releaseDay)
  }

  "the release-day checklist" should "be tracked and cover the pins the guard refuses" in {
    val doc = Paths.get(releaseDay)
    Files.exists(doc) shouldBe true
    val text = Files.readString(doc)
    List("Versions.duckdbJdbc", "Resolver.mavenLocal", "check-release-pins.sh", "refresh-quackwire")
      .foreach(term => withClue(term)(text should include(term)))
  }
