package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.PathActor._

class PathActorSpec extends ScalaTestWithActorTestKit(com.typesafe.config.ConfigFactory.parseString("""
  akka.remote.artery.canonical.port = 0
  akka.persistence.journal.plugin = "akka.persistence.journal.inmem"
""").withFallback(com.typesafe.config.ConfigFactory.load())) with AnyWordSpecLike {

  "A PathActor" must {
    "1. OPEN + ThreatPath -> THREATENED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path"))
      path ! ThreatPath(probe.ref)
      probe.expectMessage(Accepted("Threatened"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path", "THREATENED", 0, 0))
    }

    "2. THREATENED + BlockPath -> BLOCKED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-2"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      probe.expectMessage(Accepted("Threatened"))
      probe.expectMessage(Accepted("Blocked"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-2", "BLOCKED", 0, 0))
    }

    "3. BLOCKED + MaiaAbility (Gandalf) -> TEMPORARILY_OPEN, timer=2" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-3"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      probe.expectMessage(Accepted("Threatened"))
      probe.expectMessage(Accepted("Blocked"))

      path ! MaiaAbility(rotr.models.FreePeoples, probe.ref)
      probe.expectMessage(Accepted("Gandalf Opened"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-3", "TEMPORARILY_OPEN", 0, 2))
    }

    "4. TEMPORARILY_OPEN + timer=0, blocker present -> BLOCKED" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-4"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      path ! MaiaAbility(rotr.models.FreePeoples, probe.ref)
      
      // Drain messages
      probe.expectMessage(Accepted("Threatened"))
      probe.expectMessage(Accepted("Blocked"))
      probe.expectMessage(Accepted("Gandalf Opened"))

      // Decrement timers
      path ! DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(Accepted("Decremented"))
      path ! DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(Accepted("Reverted to BLOCKED")) // Hits 0 and should block

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-4", "BLOCKED", 0, 0))
    }

    "5. BLOCKED + ClearPath -> OPEN" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-5"))
      path ! ThreatPath(probe.ref)
      path ! BlockPath(probe.ref)
      path ! ClearPath(probe.ref)

      probe.expectMessage(Accepted("Threatened"))
      probe.expectMessage(Accepted("Blocked"))
      probe.expectMessage(Accepted("Cleared"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-5", "OPEN", 0, 0))
    }

    "6. Any + SearchPath -> surveillanceLevel increases (max 3)" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-6"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Accepted("Searched"))
      
      path ! SearchPath(probe.ref)
      probe.expectMessage(Rejected("Max surveillance reached"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-6", "OPEN", 3, 0))
    }

    "7. Any + MaiaAbility (Saruman) -> surveillanceLevel=3, PathCorrupted emitted" in {
      val probe = createTestProbe[Confirmation]()
      val path = spawn(PathActor("test-path-7"))
      
      path ! MaiaAbility(rotr.models.Shadow, probe.ref)
      probe.expectMessage(Accepted("Corrupted by Saruman"))

      val stateProbe = createTestProbe[PathStateResponse]()
      path ! GetState(stateProbe.ref)
      stateProbe.expectMessage(PathStateResponse("test-path-7", "OPEN", 3, 0))
    }
  }
}
