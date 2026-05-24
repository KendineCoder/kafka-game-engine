package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike

class PathActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  "A PathActor" should {
    
    "1. OPEN + ThreatPath -> THREATENED" in {
      val pathActor = testKit.spawn(PathActor("path-1"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.ThreatPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Threatened"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "THREATENED")
    }

    "2. THREATENED + BlockPath -> BLOCKED" in {
      val pathActor = testKit.spawn(PathActor("path-2"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.ThreatPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Threatened"))

      pathActor ! PathActor.BlockPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Blocked"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "BLOCKED")
    }

    "3. BLOCKED + MaiaAbility (Gandalf) -> TEMPORARILY_OPEN, timer=2" in {
      val pathActor = testKit.spawn(PathActor("path-3"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.BlockPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Blocked"))

      pathActor ! PathActor.MaiaAbilityGandalf(probe.ref)
      probe.expectMessage(PathActor.Accepted("Gandalf Opened"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "TEMPORARILY_OPEN")
      assert(state.tempOpenTurns == 2)
    }

    "4. TEMPORARILY_OPEN + timer=0, blocker present -> BLOCKED" in {
      val pathActor = testKit.spawn(PathActor("path-4"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.BlockPath(probe.ref)
      probe.receiveMessage()
      pathActor ! PathActor.MaiaAbilityGandalf(probe.ref)
      probe.receiveMessage() // timer is 2

      pathActor ! PathActor.DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(PathActor.Accepted("Decremented")) // timer is 1

      pathActor ! PathActor.DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(PathActor.Accepted("Reverted to BLOCKED")) // timer is 0

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "BLOCKED")
    }

    "5. BLOCKED + ClearPath -> OPEN" in {
      val pathActor = testKit.spawn(PathActor("path-5"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.BlockPath(probe.ref)
      probe.receiveMessage()

      pathActor ! PathActor.ClearPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Cleared"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.status == "OPEN")
    }

    "6. Any + SearchPath -> surveillanceLevel increases (max 3)" in {
      val pathActor = testKit.spawn(PathActor("path-6"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      pathActor ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      pathActor ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      pathActor ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Rejected("Max surveillance reached"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.surveillanceLevel == 3)
    }

    "7. Any + MaiaAbility (Saruman) -> surveillanceLevel=3, PathCorrupted emitted" in {
      val pathActor = testKit.spawn(PathActor("path-7"))
      val probe = testKit.createTestProbe[PathActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[PathActor.PathStateResponse]()

      pathActor ! PathActor.MaiaAbilitySaruman(probe.ref)
      probe.expectMessage(PathActor.Accepted("Corrupted by Saruman"))

      pathActor ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.surveillanceLevel == 3)
    }
  }
}
