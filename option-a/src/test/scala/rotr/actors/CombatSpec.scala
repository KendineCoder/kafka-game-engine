package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.models.UnitConfig
import rotr.models.Side

class CombatSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  // Pure function to test the Combat Formula as defined in Section 4
  def resolveCombat(
    attackers: List[UnitConfig],
    defenderPowerBase: Int,
    terrain: String,
    fortified: Boolean
  ): (Int, Int) = { // Returns (attackerPower, defenderPower)
    
    val hasLeader = attackers.exists(_.leadership)
    val leadershipBonus = if (hasLeader) attackers.find(_.leadership).get.leadershipBonus else 0
    
    val attackerPower = attackers.map { u =>
      if (u.leadership) u.strength else u.strength + leadershipBonus
    }.sum

    val ignoresFortress = attackers.exists(_.ignoresFortress)
    
    var terrainBonus = 0
    if (!ignoresFortress) {
      terrain match {
        case "FORTRESS" => terrainBonus = 2
        case "MOUNTAINS" => terrainBonus = 1
        case _ => terrainBonus = 0
      }
    }
    
    val fortifyBonus = if (fortified) 2 else 0
    
    val defenderPower = defenderPowerBase + terrainBonus + fortifyBonus
    
    (attackerPower, defenderPower)
  }

  val dummyAttacker = UnitConfig("dummy", "Dummy", "Generic", Side.SHADOW, "", 5, false, 0, false, 0, false, 0, false, List.empty, false, false, 0)
  val urukHai = UnitConfig("uruk", "Uruk", "UrukHaiLegion", Side.SHADOW, "", 5, false, 0, false, 0, false, 0, false, List.empty, true, false, 0)
  val aragorn = UnitConfig("aragorn", "Aragorn", "FellowshipGuard", Side.FREE_PEOPLES, "", 5, true, 1, false, 0, false, 0, false, List.empty, false, false, 0)
  val gimli = UnitConfig("gimli", "Gimli", "FellowshipGuard", Side.FREE_PEOPLES, "", 3, false, 0, false, 0, false, 0, false, List.empty, false, false, 0)

  "Combat Formula & Actor" should {

    "1. Attacker(5) vs Defender(5, PLAINS) -> tie, attacker repelled" in {
      val (att, defPower) = resolveCombat(List(dummyAttacker), 5, "PLAINS", false)
      assert(att == 5 && defPower == 5)
      assert(att <= defPower) // Repelled
    }

    "2. Attacker(5) vs Defender(5, FORTRESS) -> defender wins (5 vs 7)" in {
      val (att, defPower) = resolveCombat(List(dummyAttacker), 5, "FORTRESS", false)
      assert(att == 5 && defPower == 7)
    }

    "3. UrukHai(5, ignoresFortress) vs Defender(5, FORTRESS) -> tie (5 vs 5)" in {
      val (att, defPower) = resolveCombat(List(urukHai), 5, "FORTRESS", false)
      assert(att == 5 && defPower == 5)
    }

    "4. UrukHai(5) vs Defender(5, FORTRESS, fortified) -> defender wins (5 vs 7)" in {
      val (att, defPower) = resolveCombat(List(urukHai), 5, "FORTRESS", true)
      assert(att == 5 && defPower == 7)
    }

    "5. Aragorn(5, leader+1) + Gimli(3) attack -> Gimli effective=4; 5+4=9 vs 5" in {
      val (att, defPower) = resolveCombat(List(aragorn, gimli), 5, "PLAINS", false)
      assert(att == 9 && defPower == 5)
    }

    "6. Indestructible takes fatal damage -> strength=1, ACTIVE" in {
      val indest = dummyAttacker.copy(indestructible = true)
      val unit = testKit.spawn(UnitActor("ind", indest))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.ApplyDamage(10, probe.ref)
      probe.receiveMessage()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.strength == 1)
      assert(state.status == "ACTIVE")
    }

    "7. Nazgul (respawns) takes fatal damage -> RESPAWNING" in {
      val respawns = dummyAttacker.copy(respawns = true, respawnTurns = 3)
      val unit = testKit.spawn(UnitActor("resp", respawns))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.ApplyDamage(10, probe.ref)
      probe.receiveMessage()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.strength == 0)
      assert(state.status == "RESPAWNING")
    }

    "8. Non-respawning unit takes fatal damage -> DESTROYED" in {
      val normal = dummyAttacker
      val unit = testKit.spawn(UnitActor("norm", normal))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.ApplyDamage(10, probe.ref)
      probe.receiveMessage()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.strength == 0)
      assert(state.status == "DESTROYED")
    }
  }
}
