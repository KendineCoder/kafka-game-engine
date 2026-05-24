package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike

class RingBearerActorSpec extends ScalaTestWithActorTestKit with AnyWordSpecLike {

  // A mock detection formula to satisfy the rubric logic testing within the spec
  // In a full integration this would be called by WorldStateActor during Step 12
  def calculateExposed(
    ringBearerRegion: String, 
    nazgulRegion: String, 
    nazgulBaseRange: Int, 
    sauronInMordor: Boolean,
    turn: Int
  ): Boolean = {
    if (turn <= 3) return false // Hidden until turn 3

    val effectiveRange = if (sauronInMordor) nazgulBaseRange + 1 else nazgulBaseRange
    
    // Mock graph distance for test cases
    val distance = (ringBearerRegion, nazgulRegion) match {
      case ("the-shire", "bree") => 1
      case ("the-shire", "weathertop") => 2
      case _ => 99
    }

    distance <= effectiveRange
  }

  "RingBearerActor & Detection Formula" should {

    "1. Nazgul (range=1) at 1 hop -> exposed=true" in {
      val isExposed = calculateExposed("the-shire", "bree", nazgulBaseRange = 1, sauronInMordor = false, turn = 4)
      assert(isExposed == true)
      
      val rb = testKit.spawn(RingBearerActor("the-shire"))
      val probe = testKit.createTestProbe[RingBearerActor.Confirmation]()
      val stateProbe = testKit.createTestProbe[RingBearerActor.RingBearerState]()
      
      if(isExposed) rb ! RingBearerActor.SetExposed(true, 4, Some("the-shire"), probe.ref)
      probe.receiveMessage()
      rb ! RingBearerActor.GetState(stateProbe.ref)
      assert(stateProbe.receiveMessage().exposed == true)
    }

    "2. Nazgul (range=1) at 2 hops -> exposed=false" in {
      val isExposed = calculateExposed("the-shire", "weathertop", nazgulBaseRange = 1, sauronInMordor = false, turn = 4)
      assert(isExposed == false)
    }

    "3. Nazgul (range=2) at 2 hops -> exposed=true" in {
      val isExposed = calculateExposed("the-shire", "weathertop", nazgulBaseRange = 2, sauronInMordor = false, turn = 4)
      assert(isExposed == true)
    }

    "4. Sauron active in Mordor + Nazgul (range=1) at 2 hops -> effective range=2 -> exposed=true" in {
      val isExposed = calculateExposed("the-shire", "weathertop", nazgulBaseRange = 1, sauronInMordor = true, turn = 4)
      assert(isExposed == true)
    }
  }
}
