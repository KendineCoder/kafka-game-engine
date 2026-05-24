package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.models.UnitConfig
import rotr.models.Side

class UnitActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  val dummyConfig = UnitConfig(
    id = "dummy",
    name = "Dummy",
    unitClass = "FellowshipGuard",
    side = Side.FREE_PEOPLES,
    startRegion = "the-shire",
    strength = 5,
    leadership = false,
    leadershipBonus = 0,
    indestructible = false,
    detectionRange = 0,
    respawns = false,
    respawnTurns = 0,
    maia = false,
    maiaAbilityPaths = List.empty,
    ignoresFortress = false,
    canFortify = false,
    cooldown = 0
  )

  "A UnitActor" should {

    "1. AssignRoute -> route updated" in {
      val unit = testKit.spawn(UnitActor("unit1", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.AssignRoute(List("bree", "weathertop"), probe.ref)
      probe.expectMessage(UnitActor.Accepted("Route Assigned"))

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.route == List("bree", "weathertop"))
      assert(state.routeIdx == 0)
    }

    "2. Empty route + auto-advance -> RouteRejected" in {
      val unit = testKit.spawn(UnitActor("unit2", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteRejected())
    }

    "3. OPEN path + auto-advance -> unit moves" in {
      val unit = testKit.spawn(UnitActor("unit3", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.AssignRoute(List("bree"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteComplete())

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.region == "bree")
    }

    "4. BLOCKED path + auto-advance -> RouteBlocked, region unchanged" in {
      val unit = testKit.spawn(UnitActor("unit4", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.AssignRoute(List("bree"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("BLOCKED", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteBlocked())

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.region == "the-shire") // unchanged
    }

    "5. Last path + auto-advance -> RouteComplete" in {
      val unit = testKit.spawn(UnitActor("unit5", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()

      unit ! UnitActor.AssignRoute(List("bree"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteComplete())
    }

    "6. ApplyDamage (str > 0) -> strength reduced" in {
      val unit = testKit.spawn(UnitActor("unit6", dummyConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.ApplyDamage(2, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Damaged to 3"))

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.strength == 3)
    }

    "7. ApplyDamage to 0, respawns=true -> RESPAWNING" in {
      val respawnConfig = dummyConfig.copy(respawns = true, respawnTurns = 3)
      val unit = testKit.spawn(UnitActor("unit7", respawnConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Respawning"))

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "RESPAWNING")
      assert(state.strength == 0)
    }

    "8. ApplyDamage past 0, indestructible=true -> strength=1, ACTIVE" in {
      val indestConfig = dummyConfig.copy(indestructible = true)
      val unit = testKit.spawn(UnitActor("unit8", indestConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[UnitActor.UnitStateResponse]()

      unit ! UnitActor.ApplyDamage(10, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Damaged to 1"))

      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "ACTIVE")
      assert(state.strength == 1)
    }

    "9. RESPAWNING + any command -> rejected" in {
      val respawnConfig = dummyConfig.copy(respawns = true, respawnTurns = 3)
      val unit = testKit.spawn(UnitActor("unit9", respawnConfig))
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.receiveMessage() // now respawning

      unit ! UnitActor.MoveUnit("bree", probe.ref)
      probe.expectMessage(UnitActor.Rejected("Unit is respawning"))
    }

    "10. DESTROYED + any command -> rejected" in {
      val unit = testKit.spawn(UnitActor("unit10", dummyConfig)) // indestructible=false, respawns=false
      val probe = testKit.createTestProbe[UnitActor.Confirmation]()

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Destroyed"))

      unit ! UnitActor.MoveUnit("bree", probe.ref)
      probe.expectMessage(UnitActor.Rejected("Unit is destroyed"))
    }
  }
}
