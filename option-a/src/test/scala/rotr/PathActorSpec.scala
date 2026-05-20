package rotr

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.PathActor

class PathActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  "A PathActor" should {
    
    "1. OPEN + ThreatPath -> THREATENED" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-1"))
      
      path ! PathActor.ThreatPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Threatened"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.status shouldBe "THREATENED"
    }

    "2. THREATENED + BlockPath -> BLOCKED" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-2"))

      path ! PathActor.ThreatPath(probe.ref)
      probe.receiveMessage() // Threatened

      path ! PathActor.BlockPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Blocked"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.status shouldBe "BLOCKED"
    }

    "3. BLOCKED + MaiaAbility (Gandalf) -> TEMPORARILY_OPEN, timer=2" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-3"))

      path ! PathActor.BlockPath(probe.ref)
      probe.receiveMessage() // Blocked

      path ! PathActor.MaiaAbilityGandalf(probe.ref)
      probe.expectMessage(PathActor.Accepted("Gandalf Opened"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.status shouldBe "TEMPORARILY_OPEN"
      state.tempOpenTurns shouldBe 2
    }

    "4. TEMPORARILY_OPEN + timer=0, blocker present -> BLOCKED" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-4"))

      path ! PathActor.BlockPath(probe.ref)
      probe.receiveMessage()
      path ! PathActor.MaiaAbilityGandalf(probe.ref)
      probe.receiveMessage()

      path ! PathActor.DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(PathActor.Accepted("Decremented")) // timer=1

      path ! PathActor.DecrementTempTimer(blockerPresent = true, probe.ref)
      probe.expectMessage(PathActor.Accepted("Reverted to BLOCKED")) // timer=0

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.status shouldBe "BLOCKED"
    }

    "5. BLOCKED + ClearPath -> OPEN" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-5"))

      path ! PathActor.BlockPath(probe.ref)
      probe.receiveMessage() // Blocked

      path ! PathActor.ClearPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Cleared"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.status shouldBe "OPEN"
    }

    "6. Any + SearchPath -> surveillanceLevel increases (max 3)" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-6"))

      path ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      path ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      path ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Accepted("Searched"))

      path ! PathActor.SearchPath(probe.ref)
      probe.expectMessage(PathActor.Rejected("Max surveillance reached"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.surveillanceLevel shouldBe 3
    }

    "7. Any + MaiaAbility (Saruman) -> surveillanceLevel=3, PathCorrupted emitted" in {
      val probe = createTestProbe[PathActor.Confirmation]()
      val path = spawn(PathActor("path-7"))

      path ! PathActor.MaiaAbilitySaruman(probe.ref)
      probe.expectMessage(PathActor.Accepted("Corrupted by Saruman"))

      val stateProbe = createTestProbe[PathActor.PathStateResponse]()
      path ! PathActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.surveillanceLevel shouldBe 3
      
      // Attempting again should be rejected since it's already 3
      path ! PathActor.MaiaAbilitySaruman(probe.ref)
      probe.expectMessage(PathActor.Rejected("Already corrupted"))
    }
  }
}
