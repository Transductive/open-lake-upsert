package openlakeupsert

import java.util.UUID
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.iceberg.SchemaParser
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager
import org.slf4j.LoggerFactory
import scala.util.Using
import scala.util.control.NonFatal

/** Check the input before sink DDL or archival. Publish changes only after sink verification. */
private[openlakeupsert] class Checkpoint(stream: Stream, hadoop: Configuration,
                                        source: IcebergTables.TableState, keys: Seq[String]) {
  private val log = LoggerFactory.getLogger(getClass)
  private val path = new Path(stream.checkpoint)
  private val fs = path.getFileSystem(hadoop)
  private val binding = new Path(path, "_open_lake_upsert_sink")
  private val sourceFile = new Path(path, "_open_lake_upsert_source.json")
  private val metadata = new Path(path, "metadata")
  private val offsets = new Path(path, "offsets")
  private val commits = new Path(path, "commits")

  private val json = new ObjectMapper()
  private lazy val previous = Option.when(fs.exists(sourceFile)) {
    Using.resource(fs.open(sourceFile))(in => json.readTree(in))
  }
  private lazy val current = {
    val node = json.createObjectNode()
    node.put("sourceUuid", source.uuid.toString)
    val primaryKeys = node.putArray("primaryKeys")
    keys.sorted.foreach(key => primaryKeys.add(key))
    node.set[JsonNode]("schema", json.readTree(SchemaParser.toJson(source.icebergSchema)))
    node
  }

  def checkSource(evolve: Boolean): Unit = previous match {
    case Some(saved) =>
      require(fs.exists(binding), s"Missing sink UUID for checkpoint $path")
      require(saved.required("sourceUuid") == current.get("sourceUuid"),
        s"Source UUID changed for checkpoint $path. Review the source and use a fresh checkpoint if switching tables")
      require(saved.required("primaryKeys") == current.get("primaryKeys"),
        s"Primary keys changed for checkpoint $path. Review the sink and use a fresh checkpoint if changing keys")
      val priorSchema = SchemaParser.fromJson(saved.required("schema").toString)
      val added = IcebergTables.addedColumns(priorSchema, source.icebergSchema)
      require(added.isEmpty || evolve,
        s"Source columns added (${added.mkString(", ")}). Enable sink.evolveSchema to resume $path")
    case None if fs.exists(binding) || fs.exists(metadata) =>
      log.warn(s"Checkpoint $path has no source binding. Earlier source and key changes cannot be verified")
    case None => ()
  }

  def recordSource(): Unit = {
    // Recovery may have archived the entire previous checkpoint since checkSource.
    if (previous.contains(current) && fs.exists(sourceFile)) return
    val bytes = json.writeValueAsBytes(current)
    val manager = CheckpointFileManager.create(path, hadoop)
    try {
      val out = manager.createAtomic(sourceFile, overwriteIfPossible = true)
      try {
        out.write(bytes)
        out.close()
      } catch {
        case NonFatal(e) =>
          out.cancel()
          throw e
      }
    } finally manager.close()
  }

  def beforeCreate(sink: String): Unit = {
    if (fs.exists(binding) || fs.exists(metadata) || fs.exists(offsets) || fs.exists(commits)) {
      reset(s"Sink $sink is missing")
    }
  }

  def bind(sink: String, uuid: UUID): Unit = {
    if (fs.exists(binding)) {
      val previous = Using.resource(fs.open(binding))(_.readUTF())
      if (previous == uuid.toString) return
      reset(s"Sink $sink has a different Iceberg table UUID")
    }
    // Existing checkpoints from older versions acquire their binding on the first upgrade.
    Using.resource(fs.create(binding, false))(_.writeUTF(uuid.toString))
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
