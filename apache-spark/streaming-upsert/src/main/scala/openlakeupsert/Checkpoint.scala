package openlakeupsert

import java.util.UUID
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.slf4j.LoggerFactory
import scala.util.Using

/** A checkpoint belongs to one incarnation of the destination table. */
private[openlakeupsert] class Checkpoint(stream: Stream, hadoop: Configuration) {
  private val log = LoggerFactory.getLogger(getClass)
  private val path = new Path(stream.checkpoint)
  private val fs = path.getFileSystem(hadoop)
  private val binding = new Path(path, "_open_lake_upsert_sink")
  private val metadata = new Path(path, "metadata")
  private val offsets = new Path(path, "offsets")
  private val commits = new Path(path, "commits")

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
