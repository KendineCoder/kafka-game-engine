package rotr

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.UnitActor
import rotr.models.{Side, UnitConfig}

class UnitActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  val dummyConfig = UnitConfig(
    id = "dummy",
    name = "Dummy",
    unitClass = "FellowshipGuard",
    side = Side.fromString("FREE_PEOPLES"),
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
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-1", dummyConfig))
      
      unit ! UnitActor.AssignRoute(List("path-1", "path-2"), probe.ref)
      probe.expectMessage(UnitActor.Accepted("Route Assigned"))

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.route shouldBe List("path-1", "path-2")
    }

    "2. Empty route + auto-advance -> RouteRejected" in {
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-2", dummyConfig))

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteRejected())
    }

    "3. OPEN path + auto-advance -> unit moves" in {
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-3", dummyConfig))

      unit ! UnitActor.AssignRoute(List("path-1", "path-2"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.Accepted("Moved"))

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.region shouldBe "bree"
      state.routeIdx shouldBe 1
    }

    "4. BLOCKED path + auto-advance -> RouteBlocked, region unchanged" in {
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-4", dummyConfig))

      unit ! UnitActor.AssignRoute(List("path-1", "path-2"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("BLOCKED", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteBlocked())

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.region shouldBe "the-shire" // unchanged
      state.routeIdx shouldBe 0
    }

    "5. Last path + auto-advance -> RouteComplete" in {
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-5", dummyConfig))

      unit ! UnitActor.AssignRoute(List("path-1"), probe.ref)
      probe.receiveMessage()

      unit ! UnitActor.AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(UnitActor.RouteComplete())
    }

    "6. ApplyDamage (str > 0) -> strength reduced" in {
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-6", dummyConfig))

      unit ! UnitActor.ApplyDamage(2, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Damaged to 3"))

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.strength shouldBe 3
      state.status shouldBe "ACTIVE"
    }

    "7. ApplyDamage to 0, respawns=true -> RESPAWNING" in {
      val respawningConfig = dummyConfig.copy(respawns = true, respawnTurns = 3)
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-7", respawningConfig))

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Respawning"))

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.strength shouldBe 0
      state.status shouldBe "RESPAWNING"
    }

    "8. ApplyDamage past 0, indestructible=true -> strength=1, ACTIVE" in {
      val indestructibleConfig = dummyConfig.copy(indestructible = true)
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-8", indestructibleConfig))

      unit ! UnitActor.ApplyDamage(10, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Damaged to 1"))

      val stateProbe = createTestProbe[UnitActor.UnitStateResponse]()
      unit ! UnitActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.strength shouldBe 1
      state.status shouldBe "ACTIVE"
    }

    "9. RESPAWNING + any command -> rejected" in {
      val respawningConfig = dummyConfig.copy(respawns = true, respawnTurns = 3)
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-9", respawningConfig))

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.receiveMessage() // Respawning

      unit ! UnitActor.ApplyDamage(1, probe.ref)
      probe.expectMessage(UnitActor.Rejected("Unit is respawning"))
    }

    "10. DESTROYED + any command -> rejected" in {
      val destroyConfig = dummyConfig.copy(respawns = false)
      val probe = createTestProbe[UnitActor.Confirmation]()
      val unit = spawn(UnitActor("dummy-10", destroyConfig))

      unit ! UnitActor.ApplyDamage(5, probe.ref)
      probe.expectMessage(UnitActor.Accepted("Destroyed"))

      unit ! UnitActor.ApplyDamage(1, probe.ref)
      probe.expectMessage(UnitActor.Rejected("Unit is destroyed"))
    }
  }
}
