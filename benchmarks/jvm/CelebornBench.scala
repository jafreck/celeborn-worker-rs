package org.apache.celeborn.bench

import java.io.{BufferedInputStream, BufferedOutputStream, BufferedReader, DataOutputStream, FileOutputStream, InputStreamReader, OutputStream}
import java.net.{InetSocketAddress, Socket}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.{Arrays, BitSet}
import java.util.concurrent.{Callable, ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, Executors, Semaphore, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.zip.CRC32

import scala.collection.JavaConverters._
import scala.collection.mutable

import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import io.netty.buffer.Unpooled

import org.apache.celeborn.client.{LifecycleManager, ShuffleClientImpl}
import org.apache.celeborn.client.read.MetricsCallback
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.network.buffer.NettyManagedBuffer
import org.apache.celeborn.common.network.client.RpcResponseCallback
import org.apache.celeborn.common.network.protocol.{PushData, TransportMessage}
import org.apache.celeborn.common.protocol.{CompressionCodec, MessageType, PartitionLocation, PbBufferStreamEnd, PbOpenStream, PbPushDataHandShake, PbReadAddCredit, PbRegionFinish, PbRegionStart, PbStreamHandler, StreamType}
import org.apache.celeborn.common.write.PushState
import org.apache.celeborn.service.deploy.MiniClusterFeature

object JsonUtil {
  val mapper = new ObjectMapper()

  def obj(kvs: (String, Any)*): java.util.LinkedHashMap[String, AnyRef] = {
    val map = new java.util.LinkedHashMap[String, AnyRef](kvs.size)
    kvs.foreach { case (k, v) => map.put(k, v.asInstanceOf[AnyRef]) }
    map
  }

  def toJson(value: Any): String = mapper.writeValueAsString(value)

  def readMap(json: String): java.util.Map[String, AnyRef] =
    mapper.readValue(json, classOf[java.util.Map[String, AnyRef]])

  def emitEvent(eventName: String, payload: java.util.Map[String, AnyRef]): Unit = {
    System.out.println("BENCH_EVENT " + toJson(obj("event" -> eventName, "data" -> payload)))
    System.out.flush()
  }
}

final class LatencyRecorder {
  private val enabled = new AtomicBoolean(false)
  private val perBucket = new ConcurrentHashMap[String, ConcurrentLinkedQueue[java.lang.Long]]()

  def setEnabled(value: Boolean): Unit = enabled.set(value)
  def isEnabled: Boolean = enabled.get()

  def record(bucket: String, nanos: Long): Unit = {
    if (!enabled.get()) return
    perBucket
      .computeIfAbsent(bucket, _ => new ConcurrentLinkedQueue[java.lang.Long]())
      .add(java.lang.Long.valueOf(nanos))
  }

  def reset(): Unit = perBucket.clear()

  def summarize(bucketLabels: Map[String, String]): java.util.Map[String, AnyRef] = {
    val grouped = new mutable.HashMap[String, mutable.ArrayBuffer[Long]]()
    perBucket.asScala.foreach { case (bucket, queue) =>
      val label = bucketLabels.getOrElse(bucket, bucket)
      val arr = grouped.getOrElseUpdate(label, new mutable.ArrayBuffer[Long]())
      val it = queue.iterator()
      while (it.hasNext) {
        arr += it.next().longValue()
      }
    }

    val all = new mutable.ArrayBuffer[Long]()
    grouped.values.foreach(all ++= _)

    val byBucket = new java.util.LinkedHashMap[String, AnyRef]()
    grouped.toSeq.sortBy(_._1).foreach { case (label, values) =>
      byBucket.put(label, computePercentiles(values.toArray))
    }
    JsonUtil.obj("overall" -> computePercentiles(all.toArray), "by_target" -> byBucket)
  }

  def dumpSamplesToFile(path: String, bucketLabels: Map[String, String]): Unit = {
    val grouped = new mutable.HashMap[String, mutable.ArrayBuffer[Long]]()
    perBucket.asScala.foreach { case (bucket, queue) =>
      val label = bucketLabels.getOrElse(bucket, bucket)
      val arr = grouped.getOrElseUpdate(label, new mutable.ArrayBuffer[Long]())
      val it = queue.iterator()
      while (it.hasNext) {
        arr += it.next().longValue()
      }
    }
    val dos = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(path), 65536))
    try {
      dos.writeInt(grouped.size)
      grouped.toSeq.sortBy(_._1).foreach { case (label, values) =>
        val labelBytes = label.getBytes(StandardCharsets.UTF_8)
        dos.writeInt(labelBytes.length)
        dos.write(labelBytes)
        dos.writeInt(values.length)
        var i = 0
        while (i < values.length) {
          dos.writeLong(values(i))
          i += 1
        }
      }
    } finally {
      dos.close()
    }
  }

  private def computePercentiles(samples: Array[Long]): java.util.Map[String, AnyRef] = {
    if (samples.isEmpty) {
      return JsonUtil.obj("count" -> 0L)
    }
    Arrays.sort(samples)
    var sum = 0.0
    var i = 0
    while (i < samples.length) {
      sum += samples(i).toDouble
      i += 1
    }
    def pct(p: Double): Double = {
      val idx = math.min(samples.length - 1, math.max(0, math.ceil(p * samples.length).toInt - 1))
      samples(idx).toDouble / 1e6
    }
    JsonUtil.obj(
      "count" -> samples.length.toLong,
      "min_ms" -> (samples(0).toDouble / 1e6),
      "mean_ms" -> ((sum / samples.length) / 1e6),
      "p50_ms" -> pct(0.50),
      "p95_ms" -> pct(0.95),
      "p99_ms" -> pct(0.99),
      "p99_9_ms" -> pct(0.999),
      "max_ms" -> (samples(samples.length - 1).toDouble / 1e6),
    )
  }
}

final class InstrumentedPushState(conf: CelebornConf, recorder: LatencyRecorder) extends PushState(conf) {
  private val startTimes = new ConcurrentHashMap[Integer, java.lang.Long]()
  private val inFlight = new AtomicInteger(0)
  private val zeroLock = new AnyRef

  override def addBatch(batchId: Int, batchBytesSize: Int, hostAndPushPort: String): Unit = {
    inFlight.incrementAndGet()
    if (recorder.isEnabled) {
      startTimes.put(Integer.valueOf(batchId), java.lang.Long.valueOf(System.nanoTime()))
    }
    super.addBatch(batchId, batchBytesSize, hostAndPushPort)
  }

  override def removeBatch(batchId: Int, hostAndPushPort: String): Unit = {
    val start = startTimes.remove(Integer.valueOf(batchId))
    if (start != null) {
      val elapsed = System.nanoTime() - start.longValue()
      if (elapsed >= 0) {
        recorder.record(hostAndPushPort, elapsed)
      }
    }
    super.removeBatch(batchId, hostAndPushPort)
    if (inFlight.decrementAndGet() <= 0) {
      zeroLock.synchronized {
        zeroLock.notifyAll()
      }
    }
  }

  def awaitZeroInFlightFast(timeoutMs: Long): Unit = {
    val deadline = System.currentTimeMillis() + timeoutMs
    zeroLock.synchronized {
      while (inFlight.get() > 0) {
        if (exception.get() != null) throw exception.get()
        val rem = deadline - System.currentTimeMillis()
        if (rem <= 0) {
          throw new IllegalStateException(s"Timed out waiting for in-flight pushes (${inFlight.get()} remaining)")
        }
        zeroLock.wait(math.min(rem, 50L))
      }
    }
    if (exception.get() != null) throw exception.get()
  }
}

final class InstrumentedShuffleClient(
    appUniqueId: String,
    conf: CelebornConf,
    userIdentifier: UserIdentifier,
    val recorder: LatencyRecorder)
  extends ShuffleClientImpl(appUniqueId, conf, userIdentifier) {

  override def getPushState(mapKey: String): PushState = {
    pushStates.computeIfAbsent(mapKey, _ => new InstrumentedPushState(conf, recorder))
  }

  def awaitMapperInFlight(shuffleId: Int, mapId: Int, attemptId: Int, timeoutMs: Long): Unit = {
    val mapKey = s"$shuffleId-$mapId-$attemptId"
    pushStates.get(mapKey) match {
      case ips: InstrumentedPushState => ips.awaitZeroInFlightFast(timeoutMs)
      case ps: PushState if ps != null => ps.limitZeroInFlight()
      case _ => ()
    }
  }
}

object RecordCodec {
  val MAGIC: Int = 0x43454C42
  val HEADER_BYTES: Int = 20
  val TRAILER_BYTES: Int = 4

  def buildBasePayload(recordSize: Int): Array[Byte] = {
    require(recordSize >= HEADER_BYTES + TRAILER_BYTES, s"recordSize too small: $recordSize")
    val payloadLen = recordSize - HEADER_BYTES - TRAILER_BYTES
    val base = new Array[Byte](payloadLen)
    var state = 0x9E3779B97F4A7C15L
    var i = 0
    while (i < payloadLen) {
      state += 0x9E3779B97F4A7C15L
      var z = state
      z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L
      z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL
      z = z ^ (z >>> 31)
      var b = 0
      while (b < 8 && i < payloadLen) {
        base(i) = ((z >>> (b * 8)) & 0xffL).toByte
        i += 1
        b += 1
      }
    }
    base
  }

  def fillRecord(
      dst: Array[Byte],
      basePayload: Array[Byte],
      shuffleId: Int,
      partitionId: Int,
      mapId: Int,
      seq: Int,
      crc: CRC32): Unit = {
    val recordSize = dst.length
    putInt(dst, 0, MAGIC)
    putInt(dst, 4, shuffleId)
    putInt(dst, 8, partitionId)
    putInt(dst, 12, mapId)
    putInt(dst, 16, seq)
    val payloadLen = basePayload.length
    System.arraycopy(basePayload, 0, dst, HEADER_BYTES, payloadLen)
    val salt = (shuffleId * 31 ^ partitionId * 131 ^ mapId * 997 ^ seq * 4099) & 0xff
    dst(HEADER_BYTES) = (dst(HEADER_BYTES) ^ salt).toByte
    dst(HEADER_BYTES + payloadLen - 1) = (dst(HEADER_BYTES + payloadLen - 1) ^ ((seq * 17) & 0xff)).toByte
    crc.reset()
    crc.update(dst, 0, recordSize - TRAILER_BYTES)
    putInt(dst, recordSize - TRAILER_BYTES, crc.getValue.toInt)
  }

  def verifyRecord(
      buf: Array[Byte],
      offset: Int,
      recordSize: Int,
      expectedShuffleId: Int,
      expectedPartitionId: Int,
      numMappers: Int,
      recordsPerMapper: Int,
      seen: BitSet,
      crc: CRC32): Unit = {
    val magic = getInt(buf, offset)
    if (magic != MAGIC) {
      throw new IllegalStateException(f"Corrupt record magic: got 0x$magic%08x expected 0x$MAGIC%08x")
    }
    val shuffleId = getInt(buf, offset + 4)
    val partitionId = getInt(buf, offset + 8)
    val mapId = getInt(buf, offset + 12)
    val seq = getInt(buf, offset + 16)
    if (shuffleId != expectedShuffleId || partitionId != expectedPartitionId) {
      throw new IllegalStateException(
        s"Record header mismatch: got shuffle=$shuffleId partition=$partitionId expected shuffle=$expectedShuffleId partition=$expectedPartitionId")
    }
    if (mapId < 0 || mapId >= numMappers || seq < 0 || seq >= recordsPerMapper) {
      throw new IllegalStateException(
        s"Record coordinates out of range: mapId=$mapId/$numMappers seq=$seq/$recordsPerMapper")
    }
    crc.reset()
    crc.update(buf, offset, recordSize - TRAILER_BYTES)
    val actualCrc = crc.getValue.toInt
    val expectedCrc = getInt(buf, offset + recordSize - TRAILER_BYTES)
    if (actualCrc != expectedCrc) {
      throw new IllegalStateException(
        f"CRC32 mismatch for shuffle=$shuffleId part=$partitionId map=$mapId seq=$seq: got 0x$actualCrc%08x expected 0x$expectedCrc%08x")
    }
    val bitIdx = mapId * recordsPerMapper + seq
    if (seen.get(bitIdx)) {
      throw new IllegalStateException(
        s"Duplicate record detected: shuffle=$shuffleId part=$partitionId map=$mapId seq=$seq")
    }
    seen.set(bitIdx)
  }

  @inline def putInt(buf: Array[Byte], off: Int, v: Int): Unit = {
    buf(off) = (v >>> 24).toByte
    buf(off + 1) = (v >>> 16).toByte
    buf(off + 2) = (v >>> 8).toByte
    buf(off + 3) = v.toByte
  }

  @inline def getInt(buf: Array[Byte], off: Int): Int = {
    ((buf(off) & 0xff) << 24) |
      ((buf(off + 1) & 0xff) << 16) |
      ((buf(off + 2) & 0xff) << 8) |
      (buf(off + 3) & 0xff)
  }

  @inline def getLong(buf: Array[Byte], off: Int): Long = {
    (getInt(buf, off).toLong << 32) | (getInt(buf, off + 4).toLong & 0xffffffffL)
  }
}

final class BenchFrameSocket(host: String, port: Int) {
  private val socket = new Socket(host, port)
  socket.setTcpNoDelay(true)
  socket.setSoTimeout(120000)
  private val input = new BufferedInputStream(socket.getInputStream, 256 * 1024)
  private val output = new BufferedOutputStream(socket.getOutputStream, 256 * 1024)

  def send(frame: Array[Byte]): Unit = {
    output.write(frame)
    output.flush()
  }

  def readFrame(): (Int, Array[Byte]) = {
    val header = new Array[Byte](9)
    var read = 0
    while (read < 9) {
      val got = input.read(header, read, 9 - read)
      if (got < 0) throw new IllegalStateException("FrameSocket closed before frame header")
      read += got
    }
    val messageSize = RecordCodec.getInt(header, 0)
    val frameType = header(4) & 0xff
    val bodySize = RecordCodec.getInt(header, 5)
    val restLen = messageSize + bodySize
    val rest = new Array[Byte](restLen)
    read = 0
    while (read < restLen) {
      val got = input.read(rest, read, restLen - read)
      if (got < 0) throw new IllegalStateException("FrameSocket closed before frame body")
      read += got
    }
    (frameType, rest)
  }

  def close(): Unit = {
    try { socket.close() } catch { case _: Throwable => () }
  }
}

object BenchMaster {
  def main(args: Array[String]): Unit = {
    val masterPort = args(0).toInt
    val controlPort = args(1).toInt
    val storageTypes = if (args.length > 2) args(2) else "HDD"

    val masterConf = Map(
      "celeborn.master.host" -> "127.0.0.1",
      "celeborn.master.port" -> masterPort.toString,
      "celeborn.master.endpoints" -> s"127.0.0.1:$masterPort",
      "celeborn.metrics.enabled" -> "false",
      "celeborn.worker.heartbeat.timeout" -> "120s",
      "celeborn.storage.availableTypes" -> storageTypes,
      "celeborn.master.excludeWorker.autoReleaseHighWorkLoadEnabled" -> "true",
      "celeborn.master.excludeWorker.autoReleaseHighWorkLoadRatioThreshold" -> "0.0",
    )

    val cluster = new MiniClusterFeature {}
    val (master, _) = cluster.setupMiniClusterWithRandomPorts(masterConf, Map.empty, 0)

    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", controlPort), 16)
    val shutdownLatch = new CountDownLatch(1)

    def sendJson(exchange: HttpExchange, status: Int, obj: Any): Unit = {
      val bytes = JsonUtil.toJson(obj).getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      exchange.sendResponseHeaders(status, bytes.length)
      val os: OutputStream = exchange.getResponseBody
      try { os.write(bytes) } finally { os.close() }
    }

    def queryParams(exchange: HttpExchange): Map[String, String] = {
      val raw = Option(exchange.getRequestURI.getQuery).getOrElse("")
      raw.split("&").filter(_.nonEmpty).flatMap { pair =>
        val idx = pair.indexOf('=')
        if (idx > 0) Some(pair.substring(0, idx) -> pair.substring(idx + 1)) else None
      }.toMap
    }

    def route(path: String)(fn: HttpExchange => Unit): Unit = {
      server.createContext(path, new HttpHandler {
        override def handle(exchange: HttpExchange): Unit = fn(exchange)
      })
    }

    route("/wait-worker") { exchange =>
      val params = queryParams(exchange)
      val rpcPort = params.getOrElse("rpcPort", "-1").toInt
      val timeoutMs = params.getOrElse("timeoutMs", "60000").toLong
      val deadline = System.nanoTime() + timeoutMs * 1000000L
      var found: Option[org.apache.celeborn.common.meta.WorkerInfo] = None
      while (found.isEmpty && System.nanoTime() < deadline) {
        val candidate = master.statusSystem.workersMap.synchronized {
          master.statusSystem.workersMap.values().asScala.find(_.rpcPort == rpcPort)
        }
        if (candidate.isDefined && master.statusSystem.availableWorkers.contains(candidate.get)) {
          found = candidate
        } else {
          Thread.sleep(1L)
        }
      }
      found match {
        case Some(w) =>
          sendJson(exchange, 200, JsonUtil.obj(
            "registered" -> true,
            "uniqueId" -> w.toUniqueId,
            "rpcPort" -> w.rpcPort,
            "pushPort" -> w.pushPort,
            "fetchPort" -> w.fetchPort,
            "replicatePort" -> w.replicatePort,
            "registeredEpochMs" -> System.currentTimeMillis(),
          ))
        case None =>
          sendJson(exchange, 504, JsonUtil.obj(
            "registered" -> false,
            "error" -> s"Worker rpcPort=$rpcPort did not register within ${timeoutMs}ms",
          ))
      }
    }

    route("/clear-workers") { exchange =>
      master.statusSystem.workersMap.synchronized {
        master.statusSystem.workersMap.clear()
        master.statusSystem.availableWorkers.clear()
        master.statusSystem.excludedWorkers.clear()
        master.statusSystem.manuallyExcludedWorkers.clear()
        master.statusSystem.lostWorkers.clear()
        master.statusSystem.shutdownWorkers.clear()
        master.statusSystem.workerEventInfos.clear()
      }
      master.statusSystem.registeredAppAndShuffles.clear()
      sendJson(exchange, 200, JsonUtil.obj("cleared" -> true))
    }

    route("/expire-shuffles") { exchange =>
      val count = master.statusSystem.registeredAppAndShuffles.values().asScala.map(_.size).sum
      master.statusSystem.registeredAppAndShuffles.clear()
      sendJson(exchange, 200, JsonUtil.obj("expiredShuffles" -> count))
    }

    route("/shutdown") { exchange =>
      sendJson(exchange, 200, JsonUtil.obj("shuttingDown" -> true))
      shutdownLatch.countDown()
    }

    server.setExecutor(Executors.newCachedThreadPool())
    server.start()
    JsonUtil.emitEvent("master_ready", JsonUtil.obj("masterPort" -> masterPort, "controlPort" -> controlPort))

    shutdownLatch.await()
    server.stop(0)
    System.out.flush()
    System.err.flush()
    Runtime.getRuntime.halt(0)
  }
}

object BenchClient {
  private val PRIMARY_MODE: Byte = 0.toByte

  private def buildFrame(messageSize: Int, frameType: Int, rest: Array[Byte]): Array[Byte] = {
    val out = ByteBuffer.allocate(9 + rest.length)
    out.putInt(messageSize)
    out.put(frameType.toByte)
    out.putInt(rest.length - messageSize)
    out.put(rest)
    out.array()
  }

  private def rpcRequestFrame(requestId: Long, body: Array[Byte]): Array[Byte] = {
    val rest = ByteBuffer.allocate(12 + body.length)
    rest.putLong(requestId)
    rest.putInt(body.length)
    rest.put(body)
    buildFrame(12, 3, rest.array())
  }

  private def transportMessageBytes(messageType: MessageType, payload: Array[Byte]): Array[Byte] = {
    val buffer = new TransportMessage(messageType, payload).toByteBuffer()
    val bytes = new Array[Byte](buffer.remaining())
    buffer.get(bytes)
    bytes
  }

  private def parseTransportMessage(body: Array[Byte]): (Int, Array[Byte]) = {
    if (body.length < 8) throw new IllegalStateException("Transport message body too short")
    val messageType = RecordCodec.getInt(body, 0)
    val length = RecordCodec.getInt(body, 4)
    if (length != body.length - 8) throw new IllegalStateException("Transport message length mismatch")
    (messageType, body.slice(8, 8 + length))
  }

  private def intOpt(m: java.util.Map[String, AnyRef], key: String, defaultVal: Int): Int = {
    val v = m.get(key)
    if (v == null) defaultVal else v.asInstanceOf[Number].intValue()
  }

  private def boolOpt(m: java.util.Map[String, AnyRef], key: String, defaultVal: Boolean): Boolean = {
    val v = m.get(key)
    if (v == null) defaultVal else v.asInstanceOf[java.lang.Boolean].booleanValue()
  }

  private def strOpt(m: java.util.Map[String, AnyRef], key: String, defaultVal: String): String = {
    val v = m.get(key)
    if (v == null) defaultVal else v.toString
  }

  def main(args: Array[String]): Unit = {
    try {
      runMain(args)
    } catch {
      case err: Throwable =>
        err.printStackTrace(System.err)
        System.exit(1)
    }
    System.exit(0)
  }

  private def runMain(args: Array[String]): Unit = {
    val raw = new String(java.nio.file.Files.readAllBytes(java.nio.file.Paths.get(args(0))), StandardCharsets.UTF_8)
    val cfg = JsonUtil.readMap(raw)

    val mode = strOpt(cfg, "mode", "reduce")
    val masterPort = intOpt(cfg, "masterPort", 9097)
    val replicate = boolOpt(cfg, "replicate", false)
    val storageTypes = strOpt(cfg, "storageTypes", "HDD")
    val maxInFlight = intOpt(cfg, "maxInFlightPerWorker", 64)
    val connectionsPerPeer = intOpt(cfg, "connectionsPerPeer", 4)
    val ioThreads = intOpt(cfg, "clientIoThreads", 4)
    val pushBufferMaxSize = strOpt(cfg, "pushBufferMaxSize", "256K")
    val ioMode = strOpt(cfg, "ioMode", "")
    val appId = strOpt(cfg, "appId", s"celeborn-bench-${System.currentTimeMillis()}")

    val workerLabels = new mutable.HashMap[String, String]()
    val rawLabels = cfg.get("workerLabels").asInstanceOf[java.util.Map[String, AnyRef]]
    if (rawLabels != null) {
      rawLabels.asScala.foreach { case (k, v) => workerLabels.put(k, v.toString) }
    }

    val clientConf = new CelebornConf()
      .set(CelebornConf.MASTER_ENDPOINTS.key, s"127.0.0.1:$masterPort")
      .set(CelebornConf.SHUFFLE_COMPRESSION_CODEC.key, CompressionCodec.NONE.name)
      .set(CelebornConf.CLIENT_PUSH_REPLICATE_ENABLED.key, replicate.toString)
      .set(CelebornConf.CLIENT_PUSH_BUFFER_MAX_SIZE.key, pushBufferMaxSize)
      .set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_PERWORKER.key, maxInFlight.toString)
      .set(CelebornConf.CLIENT_PUSH_MAX_REQS_IN_FLIGHT_TOTAL.key, (maxInFlight * 4).toString)
      .set(CelebornConf.CLIENT_SHUFFLE_INTEGRITY_CHECK_ENABLED.key, "false")
      .set("celeborn.client.push.excludeWorkerOnFailure.enabled", "false")
      .set("celeborn.client.fetch.excludeWorkerOnFailure.enabled", "false")
      .set("celeborn.data.io.numConnectionsPerPeer", connectionsPerPeer.toString)
      .set("celeborn.push.io.threads", ioThreads.toString)
      .set("celeborn.fetch.io.threads", ioThreads.toString)
      .set(CelebornConf.ACTIVE_STORAGE_TYPES.key, storageTypes)
    if (ioMode.nonEmpty) {
      clientConf.set("celeborn.data.io.mode", ioMode)
      clientConf.set("celeborn.push.io.mode", ioMode)
      clientConf.set("celeborn.fetch.io.mode", ioMode)
    }
    if (mode == "map_partition") {
      clientConf.set("celeborn.client.shuffle.partition.type", "MAP")
    }

    val recorder = new LatencyRecorder()
    val lifecycleManager = new LifecycleManager(appId, clientConf)
    val shuffleClient = new InstrumentedShuffleClient(appId, clientConf, UserIdentifier("bench", "user"), recorder)
    shuffleClient.setupLifecycleManagerRef(lifecycleManager.self)
    val shuffleCounter = new AtomicInteger(1)
    val pendingCleanupShuffles = new mutable.ArrayBuffer[Int]()
    val coldLatencySamplesPath = strOpt(cfg, "coldLatencySamplesPath", "")
    val measureLatencySamplesPath = strOpt(cfg, "measureLatencySamplesPath", "")

    def runPhase(
        phaseCfg: java.util.Map[String, AnyRef],
        recordLatency: Boolean,
        cleanupFinal: Boolean,
        samplesDumpPath: String = ""): java.util.Map[String, AnyRef] = {
      if (recordLatency) {
        recorder.reset()
        recorder.setEnabled(true)
      } else {
        recorder.setEnabled(false)
      }
      try {
        val result = if (mode == "map_partition") {
          runMapPartitionPhase(
            appId, shuffleClient, recorder, phaseCfg, shuffleCounter,
            workerLabels.toMap, recordLatency, cleanupFinal, pendingCleanupShuffles)
        } else if (mode == "mixed_rw") {
          runMixedRwPhase(
            shuffleClient, recorder, phaseCfg, shuffleCounter,
            workerLabels.toMap, recordLatency, cleanupFinal, pendingCleanupShuffles)
        } else {
          runReducePhase(
            shuffleClient, recorder, phaseCfg, shuffleCounter,
            workerLabels.toMap, recordLatency, cleanupFinal, pendingCleanupShuffles)
        }
        if (recordLatency && samplesDumpPath.nonEmpty) {
          recorder.dumpSamplesToFile(samplesDumpPath, workerLabels.toMap)
        }
        result
      } finally {
        recorder.setEnabled(false)
      }
    }

    val clientWarmupCfg = cfg.get("clientWarmup").asInstanceOf[java.util.Map[String, AnyRef]]
    val coldCfg = cfg.get("cold").asInstanceOf[java.util.Map[String, AnyRef]]
    val warmupCfg = cfg.get("warmup").asInstanceOf[java.util.Map[String, AnyRef]]
    val measureCfg = cfg.get("measure").asInstanceOf[java.util.Map[String, AnyRef]]
    val reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))

    def applyCmdArgs(argStr: String): String = {
      var samplesPath = ""
      if (argStr.nonEmpty) {
        val m = JsonUtil.readMap(argStr)
        val rawLbls = m.get("workerLabels").asInstanceOf[java.util.Map[String, AnyRef]]
        if (rawLbls != null) {
          workerLabels.clear()
          rawLbls.asScala.foreach { case (k, v) => workerLabels.put(k, v.toString) }
        }
        val sp = m.get("samplesPath")
        if (sp != null) samplesPath = sp.toString
      }
      samplesPath
    }

    // 0. Pre-warm BenchClient & BenchMaster once per scenario against throwaway worker(s).
    if (clientWarmupCfg != null) {
      JsonUtil.emitEvent("client_warmup_done", runPhase(clientWarmupCfg, recordLatency = false, cleanupFinal = true))
    }

    // 1. Persistent trial command loop so one pre-warmed client serves all alternating trials.
    var running = true
    while (running) {
      val rawLine = reader.readLine()
      if (rawLine == null) {
        running = false
      } else {
        val line = rawLine.trim
        if (line.isEmpty) {
          // ignore blank lines
        } else if (line.equalsIgnoreCase("QUIT") || line.equalsIgnoreCase("DONE")) {
          running = false
        } else if (line.startsWith("RUN_COLD")) {
          val rest = line.substring("RUN_COLD".length).trim
          val sp = applyCmdArgs(rest)
          val dumpPath = if (sp.nonEmpty) sp else coldLatencySamplesPath
          if (coldCfg == null) {
            throw new IllegalStateException("Received RUN_COLD without cold phase config")
          }
          JsonUtil.emitEvent(
            "cold_done",
            runPhase(coldCfg, recordLatency = true, cleanupFinal = true, samplesDumpPath = dumpPath))
        } else if (line.startsWith("RUN_WARMUP")) {
          val rest = line.substring("RUN_WARMUP".length).trim
          applyCmdArgs(rest)
          JsonUtil.emitEvent("warmup_done", runPhase(warmupCfg, recordLatency = false, cleanupFinal = true))
        } else if (line.startsWith("RUN_MEASURE")) {
          val rest = line.substring("RUN_MEASURE".length).trim
          val sp = applyCmdArgs(rest)
          val dumpPath = if (sp.nonEmpty) sp else measureLatencySamplesPath
          JsonUtil.emitEvent(
            "measure_done",
            runPhase(measureCfg, recordLatency = true, cleanupFinal = false, samplesDumpPath = dumpPath))
        } else if (line.equalsIgnoreCase("CLEANUP")) {
          var cleaned = 0
          pendingCleanupShuffles.foreach { sid =>
            try {
              shuffleClient.cleanupShuffle(sid)
              cleaned += 1
            } catch { case _: Throwable => () }
          }
          pendingCleanupShuffles.clear()
          JsonUtil.emitEvent("cleanup_final_done", JsonUtil.obj("cleanedShuffles" -> cleaned))
        } else {
          throw new IllegalStateException(s"Unexpected BenchClient command: $line")
        }
      }
    }

    // All RPCs are verified and cleaned up; halt immediately to skip Netty's 2s graceful quiet period.
    System.out.flush()
    System.err.flush()
    Runtime.getRuntime.halt(0)
  }

  private def emitPhaseBoundary(phase: String, enabled: Boolean): Unit = {
    if (enabled) JsonUtil.emitEvent("phase_boundary", JsonUtil.obj("phase" -> phase))
  }

  private def cleanupIteration(
      shuffleClient: InstrumentedShuffleClient,
      shuffleId: Int,
      iter: Int,
      iterations: Int,
      cleanupFinal: Boolean,
      recordLatency: Boolean,
      pendingCleanupShuffles: mutable.ArrayBuffer[Int]): Unit = {
    if (cleanupFinal || iter + 1 < iterations) {
      emitPhaseBoundary("cleanup_start", recordLatency)
      try { shuffleClient.cleanupShuffle(shuffleId) } catch { case _: Throwable => () }
      emitPhaseBoundary("cleanup_end", recordLatency)
    } else {
      pendingCleanupShuffles += shuffleId
    }
  }

  private def buildPhaseSummary(
      mode: String,
      iterations: Int,
      totalBytesPushed: Long,
      totalBytesFetched: Long,
      totalRecordsVerified: Long,
      totalPushNanos: Long,
      totalCommitNanos: Long,
      totalFetchNanos: Long,
      totalFillNanos: Long,
      totalVerifyNanos: Long,
      recordLatency: Boolean,
      recorder: LatencyRecorder,
      workerLabels: Map[String, String],
      wallSecondsOverride: Option[Double] = None,
      extra: Seq[(String, Any)] = Nil): java.util.Map[String, AnyRef] = {
    val totalPushS = totalPushNanos.toDouble / 1e9
    val totalCommitS = totalCommitNanos.toDouble / 1e9
    val totalFetchS = totalFetchNanos.toDouble / 1e9
    val totalS = wallSecondsOverride.getOrElse(totalPushS + totalCommitS + totalFetchS)
    val pushedMiB = totalBytesPushed.toDouble / (1024.0 * 1024.0)
    val fetchedMiB = totalBytesFetched.toDouble / (1024.0 * 1024.0)

    val out = JsonUtil.obj(
      "mode" -> mode,
      "iterations" -> iterations,
      "bytesPushed" -> totalBytesPushed,
      "bytesFetched" -> totalBytesFetched,
      "recordsVerified" -> totalRecordsVerified,
      "integrityVerified" -> true,
      "pushSeconds" -> totalPushS,
      "commitSeconds" -> totalCommitS,
      "fetchSeconds" -> totalFetchS,
      "totalSeconds" -> totalS,
      "clientFillCpuSeconds" -> (totalFillNanos.toDouble / 1e9),
      "clientVerifyCpuSeconds" -> (totalVerifyNanos.toDouble / 1e9),
      "pushMiBPerSec" -> (if (totalPushS > 0.0) pushedMiB / totalPushS else 0.0),
      "fetchMiBPerSec" -> (if (totalFetchS > 0.0) fetchedMiB / totalFetchS else 0.0),
      "endToEndMiBPerSec" -> (if (totalS > 0.0) (pushedMiB + fetchedMiB) / totalS else 0.0),
    )
    extra.foreach { case (k, v) => out.put(k, v.asInstanceOf[AnyRef]) }
    if (recordLatency) {
      out.put("pushLatency", recorder.summarize(workerLabels))
    }
    out
  }

  private def executeReducePushAndCommit(
      shuffleClient: InstrumentedShuffleClient,
      pool: java.util.concurrent.ExecutorService,
      shuffleId: Int,
      attemptId: Int,
      numPartitions: Int,
      numMappers: Int,
      recordsPerMapperPerPartition: Int,
      recordSize: Int,
      useMergeData: Boolean,
      basePayload: Array[Byte],
      workerLabels: Map[String, String],
      placementCounts: mutable.HashMap[String, Int],
      emitBoundaries: Boolean): (Long, Long, Long, Long) = {
    val locMap = shuffleClient.getPartitionLocation(shuffleId, numMappers, numPartitions)
    for (p <- 0 until numPartitions) {
      val loc = locMap.get(Integer.valueOf(p))
      if (loc != null) {
        val primaryLabel = workerLabels.getOrElse(loc.hostAndPushPort(), loc.hostAndPushPort())
        val key = if (loc.getPeer != null) {
          val peerLabel = workerLabels.getOrElse(loc.getPeer.hostAndPushPort(), loc.getPeer.hostAndPushPort())
          s"${primaryLabel}->${peerLabel}"
        } else {
          primaryLabel
        }
        placementCounts.synchronized {
          placementCounts.put(key, placementCounts.getOrElse(key, 0) + 1)
        }
      }
    }

    // Phase A: Concurrent Push (pushData or mergeData/pushMergedData)
    emitPhaseBoundary("push_start", emitBoundaries)
    val pushStart = System.nanoTime()
    val mapperFutures = (0 until numMappers).map { mapId =>
      pool.submit(new Callable[(Long, Long)] {
        override def call(): (Long, Long) = {
          val buf = new Array[Byte](recordSize)
          val crc = new CRC32()
          var bytes = 0L
          var fillNanos = 0L
          var seq = 0
          while (seq < recordsPerMapperPerPartition) {
            var pIdx = 0
            while (pIdx < numPartitions) {
              val partitionId = (pIdx + mapId) % numPartitions
              val t0 = System.nanoTime()
              RecordCodec.fillRecord(buf, basePayload, shuffleId, partitionId, mapId, seq, crc)
              fillNanos += (System.nanoTime() - t0)
              if (useMergeData) {
                shuffleClient.mergeData(shuffleId, mapId, attemptId, partitionId, buf, 0, recordSize, numMappers, numPartitions)
              } else {
                shuffleClient.pushData(shuffleId, mapId, attemptId, partitionId, buf, 0, recordSize, numMappers, numPartitions)
              }
              bytes += recordSize
              pIdx += 1
            }
            seq += 1
          }
          if (useMergeData) {
            shuffleClient.pushMergedData(shuffleId, mapId, attemptId)
          }
          shuffleClient.awaitMapperInFlight(shuffleId, mapId, attemptId, 180000L)
          (bytes, fillNanos)
        }
      })
    }
    var iterPushed = 0L
    var iterFillNanos = 0L
    mapperFutures.foreach { f =>
      val (b, fn) = f.get()
      iterPushed += b
      iterFillNanos += fn
    }
    val pushEnd = System.nanoTime()
    emitPhaseBoundary("push_end", emitBoundaries)

    // Phase B: Commit (mapperEnd across all mappers)
    emitPhaseBoundary("commit_start", emitBoundaries)
    val commitStart = System.nanoTime()
    val commitFutures = (0 until numMappers).map { mapId =>
      pool.submit(new Callable[Unit] {
        override def call(): Unit = {
          shuffleClient.mapperEnd(shuffleId, mapId, attemptId, numMappers, numPartitions)
        }
      })
    }
    commitFutures.foreach(_.get())
    val commitEnd = System.nanoTime()
    emitPhaseBoundary("commit_end", emitBoundaries)

    (iterPushed, iterFillNanos, pushEnd - pushStart, commitEnd - commitStart)
  }

  private def executeReduceFetch(
      shuffleClient: InstrumentedShuffleClient,
      pool: java.util.concurrent.ExecutorService,
      shuffleId: Int,
      numPartitions: Int,
      numMappers: Int,
      numReducers: Int,
      recordsPerMapperPerPartition: Int,
      recordSize: Int,
      metricsCallback: MetricsCallback,
      emitBoundaries: Boolean): (Long, Long, Long, Long) = {
    val nextPartition = new AtomicInteger(0)
    val expectedRecordsPerPart = numMappers * recordsPerMapperPerPartition
    val expectedBytesPerPart = expectedRecordsPerPart.toLong * recordSize.toLong
    emitPhaseBoundary("fetch_start", emitBoundaries)
    val fetchStart = System.nanoTime()
    val reducerFutures = (0 until numReducers).map { reducerIdx =>
      pool.submit(new Callable[(Long, Long, Long)] {
        override def call(): (Long, Long, Long) = {
          val readBuf = new Array[Byte](65536)
          val recordBuf = new Array[Byte](recordSize)
          val crc = new CRC32()
          var fetchedBytes = 0L
          var verifiedRecords = 0L
          var verifyNanos = 0L
          var p = nextPartition.getAndIncrement()
          while (p < numPartitions) {
            val seen = new BitSet(expectedRecordsPerPart)
            val stream = shuffleClient.readPartition(
              shuffleId, shuffleId, p, 0, reducerIdx.toLong, 0, Integer.MAX_VALUE,
              null, null, null, null, null, null, metricsCallback, true)
            var partBytes = 0L
            var recPos = 0
            try {
              var n = stream.read(readBuf)
              while (n >= 0) {
                var off = 0
                while (off < n) {
                  val toCopy = math.min(recordSize - recPos, n - off)
                  System.arraycopy(readBuf, off, recordBuf, recPos, toCopy)
                  recPos += toCopy
                  off += toCopy
                  if (recPos == recordSize) {
                    val tv0 = System.nanoTime()
                    RecordCodec.verifyRecord(
                      recordBuf, 0, recordSize, shuffleId, p,
                      numMappers, recordsPerMapperPerPartition, seen, crc)
                    verifyNanos += (System.nanoTime() - tv0)
                    verifiedRecords += 1
                    recPos = 0
                  }
                }
                partBytes += n
                n = stream.read(readBuf)
              }
            } finally {
              stream.close()
            }
            if (recPos != 0 || partBytes != expectedBytesPerPart) {
              throw new IllegalStateException(
                s"Partition $p byte count mismatch: got $partBytes expected $expectedBytesPerPart (trailing=$recPos)")
            }
            if (seen.cardinality() != expectedRecordsPerPart) {
              throw new IllegalStateException(
                s"Partition $p missing records: verified ${seen.cardinality()} expected $expectedRecordsPerPart")
            }
            fetchedBytes += partBytes
            p = nextPartition.getAndIncrement()
          }
          (fetchedBytes, verifiedRecords, verifyNanos)
        }
      })
    }
    var iterFetched = 0L
    var iterVerified = 0L
    var iterVerifyNanos = 0L
    reducerFutures.foreach { f =>
      val (b, r, vn) = f.get()
      iterFetched += b
      iterVerified += r
      iterVerifyNanos += vn
    }
    val fetchEnd = System.nanoTime()
    emitPhaseBoundary("fetch_end", emitBoundaries)
    (iterFetched, iterVerified, iterVerifyNanos, fetchEnd - fetchStart)
  }

  private def runReducePhase(
      shuffleClient: InstrumentedShuffleClient,
      recorder: LatencyRecorder,
      phaseCfg: java.util.Map[String, AnyRef],
      shuffleCounter: AtomicInteger,
      workerLabels: Map[String, String],
      recordLatency: Boolean,
      cleanupFinal: Boolean,
      pendingCleanupShuffles: mutable.ArrayBuffer[Int]): java.util.Map[String, AnyRef] = {
    val numPartitions = intOpt(phaseCfg, "numPartitions", 8)
    val numMappers = intOpt(phaseCfg, "numMappers", 4)
    val numReducers = intOpt(phaseCfg, "numReducers", 4)
    val recordsPerMapperPerPartition = intOpt(phaseCfg, "recordsPerMapperPerPartition", 16)
    val recordSize = intOpt(phaseCfg, "recordSize", 65536)
    val iterations = intOpt(phaseCfg, "iterations", 1)
    val pushApi = strOpt(phaseCfg, "pushApi", "push")
    val useMergeData = pushApi.equalsIgnoreCase("merge")

    val basePayload = RecordCodec.buildBasePayload(recordSize)
    val pool = Executors.newFixedThreadPool(math.max(numMappers, numReducers))
    val iterResults = new java.util.ArrayList[java.util.Map[String, AnyRef]]()
    val placementCounts = new mutable.HashMap[String, Int]()

    var totalBytesPushed = 0L
    var totalBytesFetched = 0L
    var totalPushNanos = 0L
    var totalCommitNanos = 0L
    var totalFetchNanos = 0L
    var totalFillNanos = 0L
    var totalVerifyNanos = 0L
    var totalRecordsVerified = 0L

    val metricsCallback = new MetricsCallback {
      override def incBytesRead(bytesWritten: Long): Unit = {}
      override def incReadTime(time: Long): Unit = {}
    }

    try {
      for (iter <- 0 until iterations) {
        val shuffleId = shuffleCounter.getAndIncrement()
        val attemptId = 0

        val (iterPushed, iterFillNanos, iterPushNanos, iterCommitNanos) = executeReducePushAndCommit(
          shuffleClient, pool, shuffleId, attemptId, numPartitions, numMappers,
          recordsPerMapperPerPartition, recordSize, useMergeData, basePayload,
          workerLabels, placementCounts, emitBoundaries = recordLatency)

        val (iterFetched, iterVerified, iterVerifyNanos, iterFetchNanos) = executeReduceFetch(
          shuffleClient, pool, shuffleId, numPartitions, numMappers, numReducers,
          recordsPerMapperPerPartition, recordSize, metricsCallback, emitBoundaries = recordLatency)

        if (iterPushed != iterFetched) {
          throw new IllegalStateException(s"Total pushed ($iterPushed) != fetched ($iterFetched)")
        }

        val pushS = iterPushNanos.toDouble / 1e9
        val commitS = iterCommitNanos.toDouble / 1e9
        val fetchS = iterFetchNanos.toDouble / 1e9
        val mib = iterPushed.toDouble / (1024.0 * 1024.0)
        iterResults.add(JsonUtil.obj(
          "iteration" -> iter,
          "shuffleId" -> shuffleId,
          "bytes" -> iterPushed,
          "recordsVerified" -> iterVerified,
          "pushSeconds" -> pushS,
          "commitSeconds" -> commitS,
          "fetchSeconds" -> fetchS,
          "pushMiBPerSec" -> (mib / pushS),
          "fetchMiBPerSec" -> (mib / fetchS),
        ))

        totalBytesPushed += iterPushed
        totalBytesFetched += iterFetched
        totalPushNanos += iterPushNanos
        totalCommitNanos += iterCommitNanos
        totalFetchNanos += iterFetchNanos
        totalFillNanos += iterFillNanos
        totalVerifyNanos += iterVerifyNanos
        totalRecordsVerified += iterVerified

        cleanupIteration(shuffleClient, shuffleId, iter, iterations, cleanupFinal, recordLatency, pendingCleanupShuffles)
      }
    } finally {
      pool.shutdownNow()
    }

    val placementOut = new java.util.LinkedHashMap[String, AnyRef]()
    placementCounts.toSeq.sortBy(_._1).foreach { case (k, v) =>
      placementOut.put(k, java.lang.Integer.valueOf(v))
    }
    buildPhaseSummary(
      mode = "reduce",
      iterations = iterations,
      totalBytesPushed = totalBytesPushed,
      totalBytesFetched = totalBytesFetched,
      totalRecordsVerified = totalRecordsVerified,
      totalPushNanos = totalPushNanos,
      totalCommitNanos = totalCommitNanos,
      totalFetchNanos = totalFetchNanos,
      totalFillNanos = totalFillNanos,
      totalVerifyNanos = totalVerifyNanos,
      recordLatency = recordLatency,
      recorder = recorder,
      workerLabels = workerLabels,
      extra = Seq(
        "pushApi" -> pushApi,
        "partitionPlacement" -> placementOut,
        "perIteration" -> iterResults,
      ),
    )
  }

  private def runMixedRwPhase(
      shuffleClient: InstrumentedShuffleClient,
      recorder: LatencyRecorder,
      phaseCfg: java.util.Map[String, AnyRef],
      shuffleCounter: AtomicInteger,
      workerLabels: Map[String, String],
      recordLatency: Boolean,
      cleanupFinal: Boolean,
      pendingCleanupShuffles: mutable.ArrayBuffer[Int]): java.util.Map[String, AnyRef] = {
    val numPartitions = intOpt(phaseCfg, "numPartitions", 16)
    val numMappers = intOpt(phaseCfg, "numMappers", 4)
    val numReducers = intOpt(phaseCfg, "numReducers", 4)
    val recordsPerMapperPerPartition = intOpt(phaseCfg, "recordsPerMapperPerPartition", 32)
    val recordSize = intOpt(phaseCfg, "recordSize", 32768)
    val iterations = intOpt(phaseCfg, "iterations", 2)
    val fetchRepeats = math.max(1, intOpt(phaseCfg, "fetchRepeats", 2))
    val pushApi = strOpt(phaseCfg, "pushApi", "push")
    val useMergeData = pushApi.equalsIgnoreCase("merge")

    val basePayload = RecordCodec.buildBasePayload(recordSize)
    val pushPool = Executors.newFixedThreadPool(numMappers)
    val fetchPool = Executors.newFixedThreadPool(numReducers)
    val coordPool = Executors.newFixedThreadPool(2)
    val placementCounts = new mutable.HashMap[String, Int]()
    val iterResults = new java.util.ArrayList[java.util.Map[String, AnyRef]]()

    val metricsCallback = new MetricsCallback {
      override def incBytesRead(bytesWritten: Long): Unit = {}
      override def incReadTime(time: Long): Unit = {}
    }

    var totalBytesPushed = 0L
    var totalBytesFetched = 0L
    var totalPushNanos = 0L
    var totalCommitNanos = 0L
    var totalFetchNanos = 0L
    var totalFillNanos = 0L
    var totalVerifyNanos = 0L
    var totalRecordsVerified = 0L
    var totalOverlapNanos = 0L

    try {
      // 1. Prime pipeline with shuffle 0 outside latency/overlap measurement.
      val wasEnabled = recorder.isEnabled
      recorder.setEnabled(false)
      var prevShuffleId = shuffleCounter.getAndIncrement()
      val (primeBytes, _, _, _) = executeReducePushAndCommit(
        shuffleClient, pushPool, prevShuffleId, 0, numPartitions, numMappers,
        recordsPerMapperPerPartition, recordSize, useMergeData, basePayload,
        workerLabels, placementCounts, emitBoundaries = false)

      // 2. Concurrent Push(nextShuffle) + Fetch(prevShuffle) overlap rounds.
      if (wasEnabled) recorder.setEnabled(true)
      emitPhaseBoundary("overlap_start", recordLatency)
      for (iter <- 0 until iterations) {
        val nextShuffleId = shuffleCounter.getAndIncrement()
        val fetchTargetId = prevShuffleId
        val roundStart = System.nanoTime()

        val writerFuture = coordPool.submit(new Callable[(Long, Long, Long, Long)] {
          override def call(): (Long, Long, Long, Long) = {
            executeReducePushAndCommit(
              shuffleClient, pushPool, nextShuffleId, 0, numPartitions, numMappers,
              recordsPerMapperPerPartition, recordSize, useMergeData, basePayload,
              workerLabels, placementCounts, emitBoundaries = false)
          }
        })

        val readerFuture = coordPool.submit(new Callable[(Long, Long, Long, Long)] {
          override def call(): (Long, Long, Long, Long) = {
            var fetched = 0L
            var verified = 0L
            var verifyNanos = 0L
            var fetchNanos = 0L
            var r = 0
            while (r < fetchRepeats) {
              val (b, v, vn, fn) = executeReduceFetch(
                shuffleClient, fetchPool, fetchTargetId, numPartitions, numMappers, numReducers,
                recordsPerMapperPerPartition, recordSize, metricsCallback, emitBoundaries = false)
              fetched += b
              verified += v
              verifyNanos += vn
              fetchNanos += fn
              r += 1
            }
            try { shuffleClient.cleanupShuffle(fetchTargetId) } catch { case _: Throwable => () }
            (fetched, verified, verifyNanos, fetchNanos)
          }
        })

        val (iterPushed, iterFillNanos, iterPushNanos, iterCommitNanos) = writerFuture.get()
        val (iterFetched, iterVerified, iterVerifyNanos, iterFetchNanos) = readerFuture.get()
        val roundEnd = System.nanoTime()
        val roundNanos = roundEnd - roundStart

        if (iterPushed * fetchRepeats != iterFetched) {
          throw new IllegalStateException(
            s"Mixed RW byte mismatch: pushed=${iterPushed}x$fetchRepeats != fetched=$iterFetched")
        }

        totalBytesPushed += iterPushed
        totalBytesFetched += iterFetched
        totalPushNanos += iterPushNanos
        totalCommitNanos += iterCommitNanos
        totalFetchNanos += iterFetchNanos
        totalFillNanos += iterFillNanos
        totalVerifyNanos += iterVerifyNanos
        totalRecordsVerified += iterVerified
        totalOverlapNanos += roundNanos

        iterResults.add(JsonUtil.obj(
          "iteration" -> iter,
          "pushShuffleId" -> nextShuffleId,
          "fetchShuffleId" -> fetchTargetId,
          "bytesPushed" -> iterPushed,
          "bytesFetched" -> iterFetched,
          "overlapSeconds" -> (roundNanos.toDouble / 1e9),
          "pushSeconds" -> (iterPushNanos.toDouble / 1e9),
          "fetchSeconds" -> (iterFetchNanos.toDouble / 1e9),
        ))
        prevShuffleId = nextShuffleId
      }
      emitPhaseBoundary("overlap_end", recordLatency)
      recorder.setEnabled(false)

      // 3. Drain & verify the final pushed shuffle outside overlap timing so 100% of pushed data is verified.
      val (drainBytes, drainVerified, _, _) = executeReduceFetch(
        shuffleClient, fetchPool, prevShuffleId, numPartitions, numMappers, numReducers,
        recordsPerMapperPerPartition, recordSize, metricsCallback, emitBoundaries = false)
      if (drainBytes != primeBytes) {
        throw new IllegalStateException(s"Mixed RW final drain mismatch: got $drainBytes expected $primeBytes")
      }
      totalRecordsVerified += drainVerified

      if (cleanupFinal) {
        try { shuffleClient.cleanupShuffle(prevShuffleId) } catch { case _: Throwable => () }
      } else {
        pendingCleanupShuffles += prevShuffleId
      }
    } finally {
      coordPool.shutdownNow()
      pushPool.shutdownNow()
      fetchPool.shutdownNow()
    }

    val placementOut = new java.util.LinkedHashMap[String, AnyRef]()
    placementCounts.toSeq.sortBy(_._1).foreach { case (k, v) =>
      placementOut.put(k, java.lang.Integer.valueOf(v))
    }
    buildPhaseSummary(
      mode = "mixed_rw",
      iterations = iterations,
      totalBytesPushed = totalBytesPushed,
      totalBytesFetched = totalBytesFetched,
      totalRecordsVerified = totalRecordsVerified,
      totalPushNanos = totalPushNanos,
      totalCommitNanos = totalCommitNanos,
      totalFetchNanos = totalFetchNanos,
      totalFillNanos = totalFillNanos,
      totalVerifyNanos = totalVerifyNanos,
      recordLatency = recordLatency,
      recorder = recorder,
      workerLabels = workerLabels,
      wallSecondsOverride = Some(totalOverlapNanos.toDouble / 1e9),
      extra = Seq(
        "pushApi" -> pushApi,
        "fetchRepeats" -> fetchRepeats,
        "overlapSeconds" -> (totalOverlapNanos.toDouble / 1e9),
        "partitionPlacement" -> placementOut,
        "perIteration" -> iterResults,
      ),
    )
  }

  private def runMapPartitionPhase(
      appId: String,
      shuffleClient: InstrumentedShuffleClient,
      recorder: LatencyRecorder,
      phaseCfg: java.util.Map[String, AnyRef],
      shuffleCounter: AtomicInteger,
      workerLabels: Map[String, String],
      recordLatency: Boolean,
      cleanupFinal: Boolean,
      pendingCleanupShuffles: mutable.ArrayBuffer[Int]): java.util.Map[String, AnyRef] = {
    val numMapPartitions = intOpt(phaseCfg, "numMapPartitions", 4)
    val recordsPerPartition = intOpt(phaseCfg, "recordsPerPartition", 64)
    val recordSize = intOpt(phaseCfg, "recordSize", 32768)
    val concurrency = intOpt(phaseCfg, "concurrency", math.min(numMapPartitions, 4))
    val maxInFlight = intOpt(phaseCfg, "maxInFlightPerPartition", 16)
    val initialCredit = intOpt(phaseCfg, "initialCredit", 128)
    val iterations = intOpt(phaseCfg, "iterations", 1)

    val basePayload = RecordCodec.buildBasePayload(recordSize)
    val pool = Executors.newFixedThreadPool(concurrency)

    var totalBytesPushed = 0L
    var totalBytesFetched = 0L
    var totalPushNanos = 0L
    var totalCommitNanos = 0L
    var totalFetchNanos = 0L
    var totalFillNanos = 0L
    var totalVerifyNanos = 0L
    var totalRecordsVerified = 0L

    try {
      for (iter <- 0 until iterations) {
        val shuffleId = shuffleCounter.getAndIncrement()
        val shuffleKey = s"$appId-$shuffleId"
        val attemptId = 0

        val locations = Array.tabulate(numMapPartitions) { p =>
          shuffleClient.registerMapPartitionTask(shuffleId, numMapPartitions, p, attemptId, p)
        }

        // Phase A: Concurrent pipelined map-partition push via Celeborn Netty TransportClient
        emitPhaseBoundary("push_start", recordLatency)
        val pushStart = System.nanoTime()
        val nextPushPart = new AtomicInteger(0)
        val pushFutures = (0 until concurrency).map { _ =>
          pool.submit(new Callable[(Long, Long)] {
            override def call(): (Long, Long) = {
              val recBuf = new Array[Byte](recordSize)
              val crc = new CRC32()
              var pushedBytes = 0L
              var fillNanos = 0L
              var p = nextPushPart.getAndIncrement()
              while (p < numMapPartitions) {
                val loc = locations(p)
                val targetKey = loc.hostAndPushPort()
                val client = shuffleClient.getDataClientFactory.createClient(loc.getHost, loc.getPushPort)
                val handshake = PbPushDataHandShake.newBuilder()
                  .setShuffleKey(shuffleKey)
                  .setPartitionUniqueId(loc.getUniqueId)
                  .setAttemptId(attemptId)
                  .setNumPartitions(1)
                  .setBufferSize(recordSize + 16)
                  .build()
                client.sendRpcSync(
                  new TransportMessage(MessageType.PUSH_DATA_HAND_SHAKE, handshake.toByteArray).toByteBuffer(),
                  60000L)
                val regionStart = PbRegionStart.newBuilder()
                  .setShuffleKey(shuffleKey)
                  .setPartitionUniqueId(loc.getUniqueId)
                  .setAttemptId(attemptId)
                  .setCurrentRegionIndex(0)
                  .setIsBroadcast(false)
                  .build()
                client.sendRpcSync(
                  new TransportMessage(MessageType.REGION_START, regionStart.toByteArray).toByteBuffer(),
                  60000L)

                val sem = new Semaphore(maxInFlight)
                val failure = new AtomicReference[Throwable](null)
                val doneLatch = new CountDownLatch(recordsPerPartition)
                var seq = 0
                while (seq < recordsPerPartition) {
                  if (failure.get() != null) throw new RuntimeException(failure.get())
                  sem.acquire()
                  val tf0 = System.nanoTime()
                  RecordCodec.fillRecord(recBuf, basePayload, shuffleId, p, 0, seq, crc)
                  fillNanos += (System.nanoTime() - tf0)
                  val frameBody = new Array[Byte](16 + recordSize)
                  RecordCodec.putInt(frameBody, 0, 0)
                  RecordCodec.putInt(frameBody, 4, attemptId)
                  RecordCodec.putInt(frameBody, 8, seq)
                  RecordCodec.putInt(frameBody, 12, recordSize)
                  System.arraycopy(recBuf, 0, frameBody, 16, recordSize)
                  val pushData = new PushData(
                    PRIMARY_MODE,
                    shuffleKey,
                    loc.getUniqueId,
                    new NettyManagedBuffer(Unpooled.wrappedBuffer(frameBody)))
                  val sendNanos = if (recordLatency) System.nanoTime() else 0L
                  client.pushData(pushData, 120000L, new RpcResponseCallback {
                    override def onSuccess(response: ByteBuffer): Unit = {
                      if (recordLatency) {
                        recorder.record(targetKey, System.nanoTime() - sendNanos)
                      }
                      sem.release()
                      doneLatch.countDown()
                    }
                    override def onFailure(e: Throwable): Unit = {
                      failure.compareAndSet(null, e)
                      sem.release()
                      doneLatch.countDown()
                    }
                  })
                  pushedBytes += recordSize
                  seq += 1
                }
                if (!doneLatch.await(180L, TimeUnit.SECONDS)) {
                  throw new IllegalStateException(s"Timed out waiting for map-partition $p push callbacks")
                }
                if (failure.get() != null) throw new RuntimeException(failure.get())

                val regionFinish = PbRegionFinish.newBuilder()
                  .setShuffleKey(shuffleKey)
                  .setPartitionUniqueId(loc.getUniqueId)
                  .setAttemptId(attemptId)
                  .build()
                client.sendRpcSync(
                  new TransportMessage(MessageType.REGION_FINISH, regionFinish.toByteArray).toByteBuffer(),
                  60000L)
                p = nextPushPart.getAndIncrement()
              }
              (pushedBytes, fillNanos)
            }
          })
        }
        var iterPushed = 0L
        var iterFillNanos = 0L
        pushFutures.foreach { f =>
          val (b, fn) = f.get()
          iterPushed += b
          iterFillNanos += fn
        }
        val pushEnd = System.nanoTime()
        emitPhaseBoundary("push_end", recordLatency)

        // Phase B: Commit via mapPartitionMapperEnd
        emitPhaseBoundary("commit_start", recordLatency)
        val commitStart = System.nanoTime()
        val commitFutures = (0 until numMapPartitions).map { p =>
          pool.submit(new Callable[Unit] {
            override def call(): Unit = {
              shuffleClient.mapPartitionMapperEnd(shuffleId, p, attemptId, numMapPartitions, 1, p)
            }
          })
        }
        commitFutures.foreach(_.get())
        val commitEnd = System.nanoTime()
        emitPhaseBoundary("commit_end", recordLatency)

        // Phase C: Concurrent Credit-Stream Fetch + Exact CRC32 & BitSet Verification
        emitPhaseBoundary("fetch_start", recordLatency)
        val fetchStart = System.nanoTime()
        val nextFetchPart = new AtomicInteger(0)
        val fetchFutures = (0 until concurrency).map { _ =>
          pool.submit(new Callable[(Long, Long, Long)] {
            override def call(): (Long, Long, Long) = {
              val crc = new CRC32()
              var fetchedBytes = 0L
              var verifiedRecords = 0L
              var verifyNanos = 0L
              var p = nextFetchPart.getAndIncrement()
              while (p < numMapPartitions) {
                val loc = locations(p)
                val seen = new BitSet(recordsPerPartition)
                val sock = new BenchFrameSocket(loc.getHost, loc.getFetchPort)
                try {
                  var requestId = 1000L + p.toLong * 100000L
                  val openStream = PbOpenStream.newBuilder()
                    .setShuffleKey(shuffleKey)
                    .setFileName(loc.getFileName)
                    .setStartIndex(0)
                    .setEndIndex(0)
                    .setInitialCredit(initialCredit)
                    .setReadLocalShuffle(false)
                    .build()
                  sock.send(rpcRequestFrame(requestId, transportMessageBytes(MessageType.OPEN_STREAM, openStream.toByteArray)))
                  var streamId = -1L
                  var done = false
                  var partBytes = 0L
                  var sinceCredit = 0
                  val frameLen = 16 + recordSize
                  val frameAcc = new Array[Byte](frameLen)
                  var accPos = 0
                  while (!done) {
                    val (frameType, rest) = sock.readFrame()
                    if (frameType == 4) {
                      val length = RecordCodec.getInt(rest, 8)
                      val body = rest.slice(12, 12 + length)
                      if (body.nonEmpty) {
                        val (msgType, payload) = parseTransportMessage(body)
                        if (msgType == MessageType.STREAM_HANDLER.getNumber) {
                          streamId = PbStreamHandler.parseFrom(payload).getStreamId
                        }
                      }
                    } else if (frameType == 17) {
                      val sid = RecordCodec.getLong(rest, 0)
                      if (streamId == -1L) streamId = sid
                      var off = 8
                      while (off < rest.length) {
                        val toCopy = math.min(frameLen - accPos, rest.length - off)
                        System.arraycopy(rest, off, frameAcc, accPos, toCopy)
                        accPos += toCopy
                        off += toCopy
                        if (accPos == frameLen) {
                          val payloadLen = RecordCodec.getInt(frameAcc, 12)
                          if (payloadLen != recordSize) {
                            throw new IllegalStateException(
                              s"Map-partition $p header payloadLen=$payloadLen expected $recordSize")
                          }
                          val tv0 = System.nanoTime()
                          RecordCodec.verifyRecord(
                            frameAcc, 16, recordSize, shuffleId, p,
                            1, recordsPerPartition, seen, crc)
                          verifyNanos += (System.nanoTime() - tv0)
                          partBytes += recordSize
                          verifiedRecords += 1
                          accPos = 0
                        }
                      }
                      sinceCredit += 1
                      if (sinceCredit >= 32 && streamId != -1L) {
                        requestId += 1
                        val credit = PbReadAddCredit.newBuilder().setStreamId(streamId).setCredit(sinceCredit).build()
                        sock.send(rpcRequestFrame(requestId, transportMessageBytes(MessageType.READ_ADD_CREDIT, credit.toByteArray)))
                        sinceCredit = 0
                      }
                    } else if (frameType == 19) {
                      val sid = RecordCodec.getLong(rest, 0)
                      val backlog = RecordCodec.getInt(rest, 8)
                      if (streamId == -1L) streamId = sid
                      if (backlog > 0) {
                        requestId += 1
                        val credit = PbReadAddCredit.newBuilder().setStreamId(sid).setCredit(backlog).build()
                        sock.send(rpcRequestFrame(requestId, transportMessageBytes(MessageType.READ_ADD_CREDIT, credit.toByteArray)))
                      }
                    } else if (frameType == 3) {
                      val length = RecordCodec.getInt(rest, 8)
                      val body = rest.slice(12, 12 + length)
                      val (msgType, _) = parseTransportMessage(body)
                      if (msgType == MessageType.BUFFER_STREAM_END.getNumber) {
                        done = true
                      } else {
                        throw new IllegalStateException(s"Unexpected credit-fetch RPC type $msgType")
                      }
                    } else {
                      throw new IllegalStateException(s"Unexpected credit-fetch frame type $frameType")
                    }
                  }
                  if (streamId != -1L) {
                    requestId += 1
                    val end = PbBufferStreamEnd.newBuilder().setStreamType(StreamType.CreditStream).setStreamId(streamId).build()
                    sock.send(rpcRequestFrame(requestId, transportMessageBytes(MessageType.BUFFER_STREAM_END, end.toByteArray)))
                  }
                  val expectedBytes = recordsPerPartition.toLong * recordSize.toLong
                  if (accPos != 0 || partBytes != expectedBytes || seen.cardinality() != recordsPerPartition) {
                    throw new IllegalStateException(
                      s"Map-partition $p integrity failure: bytes=$partBytes/$expectedBytes records=${seen.cardinality()}/$recordsPerPartition trailing=$accPos")
                  }
                  fetchedBytes += partBytes
                } finally {
                  sock.close()
                }
                p = nextFetchPart.getAndIncrement()
              }
              (fetchedBytes, verifiedRecords, verifyNanos)
            }
          })
        }
        var iterFetched = 0L
        var iterVerified = 0L
        var iterVerifyNanos = 0L
        fetchFutures.foreach { f =>
          val (b, r, vn) = f.get()
          iterFetched += b
          iterVerified += r
          iterVerifyNanos += vn
        }
        val fetchEnd = System.nanoTime()
        emitPhaseBoundary("fetch_end", recordLatency)

        totalBytesPushed += iterPushed
        totalBytesFetched += iterFetched
        totalPushNanos += (pushEnd - pushStart)
        totalCommitNanos += (commitEnd - commitStart)
        totalFetchNanos += (fetchEnd - fetchStart)
        totalFillNanos += iterFillNanos
        totalVerifyNanos += iterVerifyNanos
        totalRecordsVerified += iterVerified

        cleanupIteration(shuffleClient, shuffleId, iter, iterations, cleanupFinal, recordLatency, pendingCleanupShuffles)
      }
    } finally {
      pool.shutdownNow()
    }

    buildPhaseSummary(
      mode = "map_partition",
      iterations = iterations,
      totalBytesPushed = totalBytesPushed,
      totalBytesFetched = totalBytesFetched,
      totalRecordsVerified = totalRecordsVerified,
      totalPushNanos = totalPushNanos,
      totalCommitNanos = totalCommitNanos,
      totalFetchNanos = totalFetchNanos,
      totalFillNanos = totalFillNanos,
      totalVerifyNanos = totalVerifyNanos,
      recordLatency = recordLatency,
      recorder = recorder,
      workerLabels = workerLabels,
    )
  }
}
