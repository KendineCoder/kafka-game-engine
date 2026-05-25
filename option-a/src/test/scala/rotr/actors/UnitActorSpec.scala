package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.UnitActor._
import rotr.models.{UnitConfig, FreePeoples, Shadow}

class UnitActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  val dummyConfig = UnitConfig("test-unit", "GondorArmy", FreePeoples, 5, "shire", false, false, 0)
  val indestructibleConfig = UnitConfig("indestructible", "Maia", FreePeoples, 5, "shire", false, true, 0)
  val respawnConfig = UnitConfig("nazgul", "Nazgul", Shadow, 3, "mordor", true, false, 0)

  "A UnitActor" must {
    "1. AssignRoute -> route updated" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-1", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      
      val stateProbe = createTestProbe[State]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().route == List("path-1"))
    }

    "2. Empty route + auto-advance -> RouteRejected" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-2", dummyConfig))
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      probe.expectMessage(Accepted("No route"))
    }

    "3. OPEN path + auto-advance -> unit moves" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-3", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      
      val stateProbe = createTestProbe[State]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().region == "bree")
    }

    "4. BLOCKED path + auto-advance -> RouteBlocked, region unchanged" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-4", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      unit ! AdvanceRoute("BLOCKED", "bree", probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      probe.expectMessage(Accepted("Route Blocked"))
      
      val stateProbe = createTestProbe[State]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().region == "shire")
    }

    "5. Last path + auto-advance -> RouteComplete" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-5", dummyConfig))
      unit ! AssignRoute(List("path-1"), probe.ref)
      unit ! AdvanceRoute("OPEN", "bree", probe.ref)
      
      unit ! AdvanceRoute("OPEN", "rivendell", probe.ref)
      probe.expectMessage(Accepted("Route Assigned"))
      probe.expectMessage(Accepted("Moved"))
      probe.expectMessage(Accepted("No route"))
    }

    "6. ApplyDamage (str > 0) -> strength reduced" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-6", dummyConfig))
      unit ! ApplyDamage(2, probe.ref)
      
      val stateProbe = createTestProbe[State]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().strength == 3)
    }

    "7. ApplyDamage to 0, respawns=true -> RESPAWNING" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-7", respawnConfig))
      unit ! ApplyDamage(5, probe.ref)
      
      val stateProbe = createTestProbe[State]()
      unit ! GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().status == "RESPAWNING")
    }

    "8. ApplyDamage past 0, indestructible=true -> strength=1, ACTIVE" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-8", indestructibleConfig))
      unit ! ApplyDamage(10, probe.ref)
      
      val stateProbe = createTestProbe[State]()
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
      probe.expectMessage(Accepted("Damage Applied"))
      probe.expectMessage(Rejected("Unit is RESPAWNING"))
    }

    "10. DESTROYED + any command -> rejected" in {
      val probe = createTestProbe[Confirmation]()
      val unit = spawn(UnitActor("test-10", dummyConfig))
      unit ! ApplyDamage(10, probe.ref)
      
      unit ! MoveUnit("bree", probe.ref)
      probe.expectMessage(Accepted("Damage Applied"))
      probe.expectMessage(Rejected("Unit is DESTROYED"))
    }
  }
}
