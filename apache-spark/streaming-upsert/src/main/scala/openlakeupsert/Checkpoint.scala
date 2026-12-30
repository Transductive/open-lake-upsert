package openlakeupsert

import java.io.{DataInputStream, DataOutputStream}
import java.util.UUID
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager
import org.slf4j.LoggerFactory
import scala.util.Using
import scala.util.control.NonFatal

/** Check the input before sink DDL or archival. Publish changes only after sink verification. */
private[openlakeupsert] class Checkpoint(stream: Stream, hadoop: Configuration,
                                        source: TableSnapshot, keys: Seq[String]) {
  private val log = LoggerFactory.getLogger(getClass)
  private val path = new Path(stream.checkpoint)
  private val fs = path.getFileSystem(hadoop)
  private val binding = new Path(path, "_open_lake_upsert_sink")
  private val sourceFile = new Path(path, "_open_lake_upsert_source.json")
  private val metadata = new Path(path, "metadata")
  private val offsets = new Path(path, "offsets")
  private val commits = new Path(path, "commits")

  private def readMarker[A](file: Path)(decode: DataInputStream => A): A =
    try Using.resource(fs.open(file))(decode)
    catch {
      case NonFatal(e) => throw new IllegalStateException(
        s"Cannot read checkpoint file $file. Check storage access. If damaged, restore the checkpoint " +
          "from a backup or use a fresh checkpoint to replay available source data.", e)
    }

  private def sinkUuid(): Option[UUID] = Option.when(fs.exists(binding)) {
    readMarker(binding) { in =>
      val text = in.readUTF()
      val uuid = UUID.fromString(text)
      require(uuid.toString.equalsIgnoreCase(text) && in.read() == -1, "Invalid sink UUID encoding")
      uuid
    }
  }

  private val json = new ObjectMapper()
  private lazy val previous = Option.when(fs.exists(sourceFile)) {
    readMarker(sourceFile) { in =>
      val saved = json.readTree(in)
      require(saved.required("sourceUuid").isTextual && saved.required("primaryKeys").isArray,
        "Invalid source UUID or primary keys")
      // Markers written before format selection always describe Iceberg.
      val format = saved.path("format").asText("iceberg")
      require(format == source.provider, s"Checkpoint format $format differs from ${source.provider}")
      saved -> source.savedProjection(saved.required("schema").toString)
    }
  }
  private lazy val current = {
    val node = json.createObjectNode()
    if (source.provider != "iceberg") node.put("format", source.provider)
    node.put("sourceUuid", source.uuid.toString)
    val primaryKeys = node.putArray("primaryKeys")
    keys.sorted.foreach(key => primaryKeys.add(key))
    node.set[JsonNode]("schema", json.readTree(source.checkpointSchema))
    node
  }

  def checkSource(evolve: Boolean): Unit = previous match {
    case Some((saved, priorSchema)) =>
      require(fs.exists(binding), s"Missing sink UUID at $binding. Restore the checkpoint or use a fresh checkpoint to replay")
      require(saved.required("sourceUuid") == current.get("sourceUuid"),
        s"Source UUID changed for checkpoint $path. Review the source and use a fresh checkpoint if switching tables")
      require(saved.required("primaryKeys") == current.get("primaryKeys"),
        s"Primary keys changed for checkpoint $path. Review the sink and use a fresh checkpoint if changing keys")
      val added = priorSchema.addedColumns(source.projection)
      require(added.isEmpty || evolve,
        s"Source columns added (${added.mkString(", ")}). Enable sink.evolveSchema to resume $path")
    case None if fs.exists(binding) || fs.exists(metadata) =>
      log.warn(s"Checkpoint $path has no source binding. Earlier source and key changes cannot be verified")
    case None => ()
  }

  def recordSource(): Unit = {
    // Recovery may have archived the entire previous checkpoint since checkSource.
    if (previous.exists(_._1 == current) && fs.exists(sourceFile)) return
    val bytes = json.writeValueAsBytes(current)
    writeAtomic(sourceFile, overwrite = true)(_.write(bytes))
  }

  private def writeAtomic(file: Path, overwrite: Boolean)(write: DataOutputStream => Unit): Unit = {
    val manager = CheckpointFileManager.create(path, hadoop)
    try {
      manager.mkdirs(path)
      val out = manager.createAtomic(file, overwriteIfPossible = overwrite)
      try {
        write(out)
        out.close()
      } catch {
        case NonFatal(e) =>
          out.cancel()
          throw e
      }
    } finally manager.close()
  }

  def beforeCreate(sink: String): Unit = {
    if (sinkUuid().isDefined || fs.exists(metadata) || fs.exists(offsets) || fs.exists(commits)) {
      reset(s"Sink $sink is missing")
    }
  }

  def bind(sink: String, uuid: UUID): Unit = {
    sinkUuid() match {
      case Some(previous) if previous == uuid => return
      case Some(_) => reset(s"Sink $sink has a different ${source.provider.capitalize} table UUID")
      case None => ()
    }
    // Keep the original writeUTF format and never overwrite a competing writer's UUID.
    writeAtomic(binding, overwrite = false)(_.writeUTF(uuid.toString))
  }

  private def reset(reason: String): Unit = {
    val message = s"$reason. Resuming $path would skip previously consumed source rows."
    log.warn(message)
    require(stream.dropCheckpointWhenSinkRecreated,
      s"$message Use a fresh checkpoint or set stream.dropCheckpointWhenSinkRecreated: true to replay.")
    val location = fs.makeQualified(path)
    require(!location.isRoot, "The checkpoint must be a dedicated directory")
    if (!fs.exists(binding)) {
      require(fs.exists(metadata) && fs.getFileStatus(metadata).isFile && (fs.exists(offsets) || fs.exists(commits)),
        s"Cannot identify $location as a Spark checkpoint. Use a fresh checkpoint location.")
    }
    val archive = new Path(location.getParent, s"${location.getName}.previous-${UUID.randomUUID()}")
    log.warn(s"Archiving checkpoint $location at $archive and replaying available append snapshots")
    if (!fs.rename(location, archive) || fs.exists(location)) {
      throw new IllegalStateException(s"Could not archive checkpoint $location at $archive")
    }
  }
}
