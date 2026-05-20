package rotr

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.RingBearerActor

class RingBearerActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  // Dummy graph distance to mock the map for testing
  def distance(from: String, to: String): Int = {
    if (from == to) 0
    else if (
      (from == "the-shire" && to == "bree") || (from == "bree" && to == "the-shire") ||
      (from == "bree" && to == "weathertop") || (from == "weathertop" && to == "bree")
    ) 1
    else if (
      (from == "the-shire" && to == "weathertop") || (from == "weathertop" && to == "the-shire")
    ) 2
    else 3
  }

  // Implementation of detection logic from Section 3.6
  def evaluateDetection(
    trueRegion: String, 
    nazgulRegion: String, 
    baseRange: Int, 
    sauronInMordorActive: Boolean
  ): Boolean = {
    val effectiveRange = if (sauronInMordorActive) baseRange + 1 else baseRange
    distance(nazgulRegion, trueRegion) <= effectiveRange
  }

  "RingBearerActor Detection Logic" should {

    "1. Nazgul (range=1) at 1 hop -> exposed=true" in {
      val probe = createTestProbe[RingBearerActor.Confirmation]()
      val ringBearer = spawn(RingBearerActor("the-shire"))

      val exposed = evaluateDetection("the-shire", "bree", 1, false)
      exposed shouldBe true

      ringBearer ! RingBearerActor.SetExposed(exposed, 4, Some("the-shire"), probe.ref)
      probe.expectMessage(RingBearerActor.Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerActor.RingBearerState]()
      ringBearer ! RingBearerActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.exposed shouldBe true
    }

    "2. Nazgul (range=1) at 2 hops -> exposed=false" in {
      val probe = createTestProbe[RingBearerActor.Confirmation]()
      val ringBearer = spawn(RingBearerActor("the-shire"))

      val exposed = evaluateDetection("the-shire", "weathertop", 1, false)
      exposed shouldBe false

      ringBearer ! RingBearerActor.SetExposed(exposed, 4, None, probe.ref)
      probe.expectMessage(RingBearerActor.Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerActor.RingBearerState]()
      ringBearer ! RingBearerActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.exposed shouldBe false
    }

    "3. Nazgul (range=2) at 2 hops -> exposed=true" in {
      val probe = createTestProbe[RingBearerActor.Confirmation]()
      val ringBearer = spawn(RingBearerActor("the-shire"))

      val exposed = evaluateDetection("the-shire", "weathertop", 2, false)
      exposed shouldBe true

      ringBearer ! RingBearerActor.SetExposed(exposed, 4, Some("the-shire"), probe.ref)
      probe.expectMessage(RingBearerActor.Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerActor.RingBearerState]()
      ringBearer ! RingBearerActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.exposed shouldBe true
    }

    "4. Sauron active in Mordor + Nazgul (range=1) at 2 hops -> effective range=2 -> exposed=true" in {
      val probe = createTestProbe[RingBearerActor.Confirmation]()
      val ringBearer = spawn(RingBearerActor("the-shire"))

      val exposed = evaluateDetection("the-shire", "weathertop", 1, true)
      exposed shouldBe true

      ringBearer ! RingBearerActor.SetExposed(exposed, 4, Some("the-shire"), probe.ref)
      probe.expectMessage(RingBearerActor.Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerActor.RingBearerState]()
      ringBearer ! RingBearerActor.GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      state.exposed shouldBe true
    }
  }
}
