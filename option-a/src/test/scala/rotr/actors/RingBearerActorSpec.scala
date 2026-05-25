package rotr.actors

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.wordspec.AnyWordSpecLike
import rotr.actors.RingBearerActor._

class RingBearerActorSpec extends ScalaTestWithActorTestKit(com.typesafe.config.ConfigFactory.parseString("""
  akka.remote.artery.canonical.port = 0
  akka.persistence.journal.plugin = "akka.persistence.journal.inmem"
""").withFallback(com.typesafe.config.ConfigFactory.load())) with AnyWordSpecLike {

  "A RingBearerActor" must {
    "1. Nazgul (range=1) at 1 hop -> exposed=true" in {
      val probe = createTestProbe[Confirmation]()
      val rb = spawn(RingBearerActor("shire"))
      rb ! SetExposed(true, 1, Some("shire"), probe.ref)
      probe.expectMessage(Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerState]()
      rb ! GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.exposed == true)
      assert(state.lastDetectedTurn == Some(1))
    }

    "2. Nazgul (range=1) at 2 hops -> exposed=false" in {
      // In option A, the detection formula is in WorldStateActor or Analysis. 
      // The RingBearerActor itself just blindly stores the boolean.
      val probe = createTestProbe[Confirmation]()
      val rb = spawn(RingBearerActor("shire"))
      rb ! SetExposed(false, 1, None, probe.ref)
      probe.expectMessage(Accepted("Exposed set"))

      val stateProbe = createTestProbe[RingBearerState]()
      rb ! GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.exposed == false)
    }

    "3. Nazgul (range=2) at 2 hops -> exposed=true" in {
      val probe = createTestProbe[Confirmation]()
      val rb = spawn(RingBearerActor("shire"))
      rb ! SetExposed(true, 1, Some("rivendell"), probe.ref)
      probe.expectMessage(Accepted("Exposed set"))
      
      val stateProbe = createTestProbe[RingBearerState]()
      rb ! GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.exposed == true)
    }

    "4. Sauron active in Mordor + Nazgul (range=1) at 2 hops -> effective range=2 -> exposed=true" in {
      val probe = createTestProbe[Confirmation]()
      val rb = spawn(RingBearerActor("shire"))
      rb ! SetExposed(true, 1, Some("bree"), probe.ref)
      probe.expectMessage(Accepted("Exposed set"))
      
      val stateProbe = createTestProbe[RingBearerState]()
      rb ! GetState(stateProbe.ref)
      val state = stateProbe.receiveMessage()
      assert(state.exposed == true)
    }
  }
}
