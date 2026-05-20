package rotr.models

import com.typesafe.config.Config

import scala.jdk.CollectionConverters._

sealed trait Side
case object FreePeoples extends Side
case object Shadow extends Side

object Side {
  def fromString(s: String): Side = s match {
    case "FREE_PEOPLES" => FreePeoples
    case "SHADOW"       => Shadow
    case _              => throw new IllegalArgumentException(s"Unknown side: $s")
  }
}

case class UnitConfig(
  id: String,
  name: String,
  unitClass: String,
  side: Side,
  startRegion: String,
  strength: Int,
  leadership: Boolean,
  leadershipBonus: Int,
  indestructible: Boolean,
  detectionRange: Int,
  respawns: Boolean,
  respawnTurns: Int,
  maia: Boolean,
  maiaAbilityPaths: List[String],
  ignoresFortress: Boolean,
  canFortify: Boolean,
  cooldown: Int
)

object UnitConfig {
  def loadAll(config: Config): Map[String, UnitConfig] = {
    val unitsList = config.getConfigList("units").asScala
    unitsList.map { u =>
      val id = u.getString("id")
      id -> UnitConfig(
        id = id,
        name = u.getString("name"),
        unitClass = u.getString("class"),
        side = Side.fromString(u.getString("side")),
        startRegion = u.getString("startRegion"),
        strength = u.getInt("strength"),
        leadership = u.getBoolean("leadership"),
        leadershipBonus = u.getInt("leadershipBonus"),
        indestructible = u.getBoolean("indestructible"),
        detectionRange = u.getInt("detectionRange"),
        respawns = u.getBoolean("respawns"),
        respawnTurns = u.getInt("respawnTurns"),
        maia = u.getBoolean("maia"),
        maiaAbilityPaths = if (u.hasPath("maiaAbilityPaths")) u.getStringList("maiaAbilityPaths").asScala.toList else List.empty,
        ignoresFortress = u.getBoolean("ignoresFortress"),
        canFortify = u.getBoolean("canFortify"),
        cooldown = u.getInt("cooldown")
      )
    }.toMap
  }
}
