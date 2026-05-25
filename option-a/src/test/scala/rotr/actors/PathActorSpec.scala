package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.PathActor._

class PathActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  "A PathActor" must {
    "1. OPEN + ThreatPath -> THREATENED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path"))
      path ! ThreatPath(probe.ref)
      probe.expectMessage(Accepted("Path Threatened"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path", "THREATENED", 0, 0))
    }

    "2. THREATENED + BlockPath -> BLOCKED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-2"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      probe.expectMessage(Accepted("Path Threatened"))
      probe.expectMessage(Accepted("Path Blocked"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-2", "BLOCKED", 0, 0))
    }

    "3. BLOCKED + MaiaAbility (Gandalf) -> TEMPORARILY_OPEN, timer=2" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-3"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      probe.expectMessage(Accepted("Path Threatened"))
      probe.expectMessage(Accepted("Path Blocked"))

      path ! MaiaAbility("gandalf", probe.ref)
      probe.expectMessage(Accepted("Path Temporarily Opened"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-3", "TEMPORARILY_OPEN", 0, 2))
    }

    "4. TEMPORARILY_OPEN + timer=0, blocker present -> BLOCKED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-4"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      path ! MaiaAbility("gandalf", probe.ref)
      
      // Drain messages
      probe.expectMessage(Accepted("Path Threatened"))
      probe.expectMessage(Accepted("Path Blocked"))
      probe.expectMessage(Accepted("Path Temporarily Opened"))

      // Decrement timers
      path ! DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(Accepted("Timer decremented"))
      path ! DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(Accepted("Timer decremented")) // Hits 0 and should block

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-4", "BLOCKED", 0, 0))
    }

    "5. BLOCKED + ClearPath -> OPEN" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-5"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      path ! ClearPath(probe.ref)

      probe.expectMessage(Accepted("Path Threatened"))
      probe.expectMessage(Accepted("Path Blocked"))
      probe.expectMessage(Accepted("Path Cleared"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-5", "OPEN", 0, 0))
    }

    "6. Any + SearchPath -> surveillanceLevel increases (max 3)" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-6"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Path Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Path Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Path Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Path Searched (Max Level)"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-6", "OPEN", 3, 0))
    }

    "7. Any + MaiaAbility (Saruman) -> surveillanceLevel=3, PathCorrupted emitted" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-7"))
      
      path ! MaiaAbility("saruman", probe.ref)
      probe.expectMessage(Accepted("Path Corrupted"))

      val stateProbe = createTestProbe[State]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(State("test-path-7", "OPEN", 3, 0))
    }
  }
}
