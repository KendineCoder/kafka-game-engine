package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}
import akka.actor.typed.SupervisorStrategy
import scala.concurrent.duration._

object PathActor {
  case class IllegalTransitionException(msg: String) extends RuntimeException(msg)

  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("PathActor")

  // Commands
  sealed trait Command
  case class BlockPath(replyTo: ActorRef[Confirmation]) extends Command
  case class ThreatPath(replyTo: ActorRef[Confirmation]) extends Command
  case class ClearPath(replyTo: ActorRef[Confirmation]) extends Command
  case class MaiaAbility(side: rotr.models.Side, replyTo: ActorRef[Confirmation]) extends Command
  case class DecrementTempTimer(blockerPresent: Boolean, replyTo: ActorRef[Confirmation]) extends Command
  case class SearchPath(replyTo: ActorRef[Confirmation]) extends Command
  case class GetState(replyTo: ActorRef[PathStateResponse]) extends Command

  // Replies
  sealed trait Confirmation
  case class Accepted(msg: String) extends Confirmation
  case class Rejected(reason: String) extends Confirmation
  case class PathStateResponse(id: String, status: String, surveillanceLevel: Int, tempOpenTurns: Int)

  // Events
  sealed trait Event
  case class PathStatusChanged(newStatus: String, tempOpenTurns: Int) extends Event
  case class SurveillanceLevelChanged(newLevel: Int) extends Event
  case class PathCorrupted() extends Event

  // State
  case class State(
    id: String,
    status: String = "OPEN",
    surveillanceLevel: Int = 0,
    tempOpenTurns: Int = 0
  )

  def apply(pathId: String): Behavior[Command] = {
    Behaviors.supervise(
      Behaviors.supervise(
    EventSourcedBehavior[Command, Event, State](
      persistenceId = PersistenceId(TypeKey.name, pathId),
      emptyState = State(id = pathId),
      commandHandler = (state, command) => handleCommand(pathId, state, command),
      eventHandler = (state, event) => handleEvent(state, event)
    )
    ).onFailure[IllegalTransitionException](SupervisorStrategy.resume)
    ).onFailure[Exception](
      SupervisorStrategy.restartWithBackoff(minBackoff = 200.millis, maxBackoff = 30.seconds, randomFactor = 0.2)
        .withMaxRestarts(5)
    )
  }

  private def handleCommand(pathId: String, state: State, command: Command): ReplyEffect[Event, State] = {
    command match {
      case BlockPath(replyTo) =>
        state.status match {
          case "OPEN" | "THREATENED" =>
            Effect.persist(PathStatusChanged("BLOCKED", 0)).thenReply(replyTo)(_ => Accepted("Blocked"))
          case _ =>
            Effect.reply(replyTo)(Rejected(s"Cannot BlockPath from ${state.status}"))
        }

      case ThreatPath(replyTo) =>
        state.status match {
          case "OPEN" =>
            Effect.persist(PathStatusChanged("THREATENED", 0)).thenReply(replyTo)(_ => Accepted("Threatened"))
          case _ =>
            Effect.reply(replyTo)(Rejected(s"Cannot ThreatPath from ${state.status}"))
        }

      case ClearPath(replyTo) =>
        state.status match {
          case "THREATENED" | "BLOCKED" =>
            Effect.persist(PathStatusChanged("OPEN", 0)).thenReply(replyTo)(_ => Accepted("Cleared"))
          case _ =>
            Effect.reply(replyTo)(Rejected(s"Cannot ClearPath from ${state.status}"))
        }

      case MaiaAbility(side, replyTo) =>
        side match {
          case rotr.models.FreePeoples =>
            state.status match {
              case "BLOCKED" =>
                Effect.persist(PathStatusChanged("TEMPORARILY_OPEN", 2)).thenReply(replyTo)(_ => Accepted("Gandalf Opened"))
              case _ =>
                Effect.reply(replyTo)(Rejected("Gandalf ability only applies to BLOCKED paths"))
            }
          case rotr.models.Shadow =>
            if (state.surveillanceLevel < 3) {
              Effect.persist(PathCorrupted()).thenReply(replyTo)(_ => Accepted("Corrupted by Saruman"))
            } else {
              Effect.reply(replyTo)(Rejected("Already corrupted"))
            }
        }

      case DecrementTempTimer(blockerPresent, replyTo) =>
        if (state.status == "TEMPORARILY_OPEN") {
          if (state.tempOpenTurns > 1) {
            Effect.persist(PathStatusChanged("TEMPORARILY_OPEN", state.tempOpenTurns - 1)).thenReply(replyTo)(_ => Accepted("Decremented"))
          } else {
            val nextStatus = if (blockerPresent) "BLOCKED" else "OPEN"
            Effect.persist(PathStatusChanged(nextStatus, 0)).thenReply(replyTo)(_ => Accepted(s"Reverted to $nextStatus"))
          }
        } else {
          Effect.reply(replyTo)(Rejected("Not temporarily open"))
        }

      case SearchPath(replyTo) =>
        if (state.surveillanceLevel < 3) {
          Effect.persist(SurveillanceLevelChanged(state.surveillanceLevel + 1)).thenReply(replyTo)(_ => Accepted("Searched"))
        } else {
          Effect.reply(replyTo)(Rejected("Max surveillance reached"))
        }


      case GetState(replyTo) =>
        Effect.reply(replyTo)(PathStateResponse(state.id, state.status, state.surveillanceLevel, state.tempOpenTurns))
    }
  }

  private def handleEvent(state: State, event: Event): State = {
    event match {
      case PathStatusChanged(newStatus, turns) =>
        state.copy(status = newStatus, tempOpenTurns = turns)
      case SurveillanceLevelChanged(newLevel) =>
        state.copy(surveillanceLevel = newLevel)
      case PathCorrupted() =>
        state.copy(surveillanceLevel = 3)
    }
  }
}
