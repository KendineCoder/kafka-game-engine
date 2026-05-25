package rotr.models

import com.typesafe.config.Config
import scala.jdk.CollectionConverters._

sealed trait Terrain { def bonus: Int }
case object Plains extends Terrain { val bonus = 0 }
case object Mountains extends Terrain { val bonus = 2 }
case object Forest extends Terrain { val bonus = 1 }
case object Fortress extends Terrain { val bonus = 1 }
case object Volcanic extends Terrain { val bonus = 0 }
case object Swamp extends Terrain { val bonus = 1 }

object Terrain {
  def fromString(s: String): Terrain = s match {
    case "PLAINS"    => Plains
    case "MOUNTAINS" => Mountains
    case "FOREST"    => Forest
    case "FORTRESS"  => Fortress
    case "VOLCANIC"  => Volcanic
    case "SWAMP"     => Swamp
    case _           => throw new IllegalArgumentException(s"Unknown terrain: $s")
  }
}

sealed trait SpecialRole
case object RingBearerStart extends SpecialRole
case object RingDestructionSite extends SpecialRole
case object ShadowStronghold extends SpecialRole
case object NoneRole extends SpecialRole

object SpecialRole {
  def fromString(s: String): SpecialRole = s match {
    case "RING_BEARER_START"     => RingBearerStart
    case "RING_DESTRUCTION_SITE" => RingDestructionSite
    case "SHADOW_STRONGHOLD"     => ShadowStronghold
    case "NONE"                  => NoneRole
    case _                       => throw new IllegalArgumentException(s"Unknown role: $s")
  }
}

case class RegionConfig(
  id: String,
  name: String,
  terrain: Terrain,
  specialRole: SpecialRole,
  startControl: String, // FREE_PEOPLES, SHADOW, NEUTRAL
  startThreat: Int
)

case class PathConfig(
  id: String,
  pathId: String,
  from: String,
  to: String,
  cost: Int
)

case class MapConfig(
  regions: Map[String, RegionConfig],
  paths: Map[String, PathConfig]
)

object MapConfig {
  def loadAll(config: Config): MapConfig = {
    val regionsList = config.getConfigList("regions").asScala
    val regions = regionsList.map { r =>
      val id = r.getString("id")
      id -> RegionConfig(
        id = id,
        name = r.getString("name"),
        terrain = Terrain.fromString(r.getString("terrain")),
        specialRole = SpecialRole.fromString(r.getString("specialRole")),
        startControl = r.getString("startControl"),
        startThreat = r.getInt("startThreat")
      )
    }.toMap

    val pathsList = config.getConfigList("paths").asScala
    val paths = pathsList.map { p =>
      val pathId = p.getString("pathId")
      pathId -> PathConfig(
        id = p.getString("id"),
        pathId = pathId,
        from = p.getString("from"),
        to = p.getString("to"),
        cost = p.getInt("cost")
      )
    }.toMap

    MapConfig(regions, paths)
  }
}
