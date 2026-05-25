package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}
import rotr.models.Side

object RegionActor {
  case class IllegalOrderException(msg: String) extends RuntimeException(msg)

  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("RegionActor")

  // Commands
  sealed trait Command
  case class UpdateControl(newController: String, replyTo: ActorRef[Confirmation]) extends Command
  case class Fortify(replyTo: ActorRef[Confirmation]) extends Command
  case class DecrementFortify(replyTo: ActorRef[Confirmation]) extends Command
  case class ResolveBattle(attackerWon: Boolean, replyTo: ActorRef[Confirmation]) extends Command
  case class UpdateUnitsPresent(unitId: String, isEntering: Boolean, replyTo: ActorRef[Confirmation]) extends Command
  case class GetState(replyTo: ActorRef[RegionStateResponse]) extends Command

  // Replies
  sealed trait Confirmation
  case class Accepted(msg: String) extends Confirmation
  case class Rejected(reason: String) extends Confirmation
  case class RegionStateResponse(
    id: String,
    controlledBy: String,
    threatLevel: Int,
    terrainBonus: Int,
    fortified: Boolean,
    fortifyTurns: Int,
    unitsPresent: Set[String]
  )

  // Events
  sealed trait Event
  case class RegionControlChanged(newController: String) extends Event
  case class RegionFortified() extends Event
  case class FortificationExpired() extends Event
  case class BattleResolved(attackerWon: Boolean) extends Event
  case class IsengardDestroyed() extends Event
  case class UnitEnteredRegion(unitId: String) extends Event
  case class UnitLeftRegion(unitId: String) extends Event
  case class FortificationDecremented() extends Event

  // State
  case class State(
    id: String,
    controlledBy: String = "NEUTRAL",
    threatLevel: Int = 0,
    terrainBonus: Int = 0,
    fortified: Boolean = false,
    fortifyTurns: Int = 0,
    unitsPresent: Set[String] = Set.empty
  )

  def apply(regionId: String, initialControl: String, initialThreat: Int, terrainBonus: Int): Behavior[Command] = {
    import akka.actor.typed.SupervisorStrategy
    import scala.concurrent.duration._

    Behaviors.supervise(
      Behaviors.supervise(
        EventSourcedBehavior[Command, Event, State](
          persistenceId = PersistenceId(TypeKey.name, regionId),
          emptyState = State(id = regionId, controlledBy = initialControl, threatLevel = initialThreat, terrainBonus = terrainBonus),
          commandHandler = (state, command) => handleCommand(regionId, state, command),
          eventHandler = (state, event) => handleEvent(state, event)
        )
      ).onFailure[IllegalOrderException](SupervisorStrategy.resume)
    ).onFailure[Exception](
      SupervisorStrategy.restartWithBackoff(minBackoff = 200.millis, maxBackoff = 30.seconds, randomFactor = 0.2)
        .withMaxRestarts(5)
    )
  }

  private def handleCommand(regionId: String, state: State, command: Command): ReplyEffect[Event, State] = {
    command match {
      case UpdateControl(newController, replyTo) =>
        if (state.controlledBy != newController) {
          val events = scala.collection.mutable.ListBuffer[Event]()
          events += RegionControlChanged(newController)
          if (regionId == "isengard" && newController == "FREE_PEOPLES") {
            events += IsengardDestroyed()
          }
          Effect.persist(events.toList).thenReply(replyTo)(_ => Accepted("Control updated"))
        } else {
          Effect.reply(replyTo)(Accepted("Already controls"))
        }

      case Fortify(replyTo) =>
        Effect.persist(RegionFortified()).thenReply(replyTo)(_ => Accepted("Fortified"))

      case DecrementFortify(replyTo) =>
        if (state.fortified) {
          if (state.fortifyTurns > 1) {
            Effect.persist(FortificationDecremented()).thenReply(replyTo)(_ => Accepted("Decremented"))
          } else {
            Effect.persist(FortificationExpired()).thenReply(replyTo)(_ => Accepted("Expired"))
          }
        } else {
          Effect.reply(replyTo)(Rejected("Not fortified"))
        }

      case ResolveBattle(attackerWon, replyTo) =>
        Effect.persist(BattleResolved(attackerWon)).thenReply(replyTo)(_ => Accepted("Resolved"))

      case UpdateUnitsPresent(unitId, isEntering, replyTo) =>
        if (isEntering) {
          Effect.persist(UnitEnteredRegion(unitId)).thenReply(replyTo)(_ => Accepted("Entered"))
        } else {
          Effect.persist(UnitLeftRegion(unitId)).thenReply(replyTo)(_ => Accepted("Left"))
        }

      case GetState(replyTo) =>
        Effect.reply(replyTo)(RegionStateResponse(
          state.id, state.controlledBy, state.threatLevel, state.terrainBonus, state.fortified, state.fortifyTurns, state.unitsPresent
        ))
    }
  }

  private def handleEvent(state: State, event: Event): State = {
    event match {
      case RegionControlChanged(c) => state.copy(controlledBy = c)
      case RegionFortified() => state.copy(fortified = true, fortifyTurns = 2)
      case FortificationDecremented() => state.copy(fortifyTurns = state.fortifyTurns - 1)
      case FortificationExpired() => state.copy(fortified = false, fortifyTurns = 0)
      case BattleResolved(_) => state
      case IsengardDestroyed() => state
      case UnitEnteredRegion(u) => state.copy(unitsPresent = state.unitsPresent + u)
      case UnitLeftRegion(u) => state.copy(unitsPresent = state.unitsPresent - u)
    }
  }
}
