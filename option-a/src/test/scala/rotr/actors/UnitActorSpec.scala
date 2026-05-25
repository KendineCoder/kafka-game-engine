package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.UnitActor._
import rotr.models.{UnitConfig, FreePeoples, Shadow}

class UnitActorSpec extends ScalaTestWithActorTestKit(com.typesafe.config.ConfigFactory.parseString("""
  akka.remote.artery.canonical.port = 0
  akka.persistence.journal.plugin = "akka.persistence.journal.inmem"
""").withFallback(com.typesafe.config.ConfigFactory.load())) with AnyWordSpecLike {

  val dummyConfig = UnitConfig(
    id="test-unit", name="Test Unit", unitClass="GondorArmy", side=FreePeoples,
    startRegion="shire", strength=5, leadership=false, leadershipBonus=0,
    indestructible=false, detectionRange=0, respawns=false, respawnTurns=0,
    maia=false, maiaAbilityPaths=List.empty, ignoresFortress=false, canFortify=false, cooldown=0
  )
  val indestructibleConfig = UnitConfig(
    id="indestructible", name="Indestructible", unitClass="Maia", side=FreePeoples,
    startRegion="shire", strength=5, leadership=false, leadershipBonus=0,
    indestructible=true, detectionRange=0, respawns=false, respawnTurns=0,
    maia=true, maiaAbilityPaths=List.empty, ignoresFortress=false, canFortify=false, cooldown=0
  )
  val respawnConfig = UnitConfig(
    id="nazgul", name="Nazgul", unitClass="Nazgul", side=Shadow,
    startRegion="mordor", strength=3, leadership=false, leadershipBonus=0,
    indestructible=false, detectionRange=1, respawns=true, respawnTurns=3,
    maia=false, maiaAbilityPaths=List.empty, ignoresFortress=false, canFortify=false, cooldown=0
  )

  "A UnitActor" must {
    "1. AssignRoute -> route updated" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-1", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().route == List("path-1"))
    }

    "2. Empty route + auto-advance -> RouteRejected" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-2", dummyConfig))
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(RouteRejected())
    }

    "3. OPEN path + auto-advance -> unit moves" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-3", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().region == "bree")
    }

    "4. BLOCKED path + auto-advance -> RouteBlocked, region unchanged" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-4", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      unit ! AdvanceRoute("BLOCKED", "bree", probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      probe.expectMessage(RouteBlocked())
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().region == "shire")
    }

    "5. Last path + auto-advance -> RouteComplete" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-5", dummyConfig))
      unit ! AssignRoute(List("path-1", "path-2"), probe.ref)
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      
      unit ! AdvanceRoute("OPEN", "rivendell", probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      probe.expectMessage(Accepted("Moved"))
      probe.expectMessage(RouteComplete())
    }

    "6. ApplyDamage (str > 0) -> strength reduced" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-6", dummyConfig))
      unit ! ApplyDamage(2, probe.ref)
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().strength == 3)
    }

    "7. ApplyDamage to 0, respawns=true -> RESPAWNING" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-7", respawnConfig))
      unit ! ApplyDamage(5, probe.ref)
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().status == "RESPAWNING")
    }

    "8. ApplyDamage past 0, indestructible=true -> strength=1, ACTIVE" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-8", indestructibleConfig))
      unit ! ApplyDamage(10, probe.ref)
      
      val stateProbe = createTestProbe[UnitStateResponse]()
      unit ! GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.strength == 1)
      assert(state.status == "ACTIVE")
    }

    "9. RESPAWNING + any command -> rejected" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-9", respawnConfig))
      unit ! ApplyDamage(5, probe.ref)
      
      unit ! MoveUnit("bree", probe.ref)
      probe.expectMessage(Accepted("Respawning"))
      probe.expectMessage(Rejected("Unit is respawning"))
    }

    "10. DESTROYED + any command -> rejected" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-10", dummyConfig))
      unit ! ApplyDamage(10, probe.ref)
      
      unit ! MoveUnit("bree", probe.ref)
      probe.expectMessage(Accepted("Destroyed"))
      probe.expectMessage(Rejected("Unit is destroyed"))
    }
  }
}
