package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}

import akka.cluster.sharding.typed.scaladsl.EntityTypeKey

object RingBearerActor {
  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("RingBearerActor")

  // Commands
  sealed trait Command
  case class AssignRoute(route: List[String], replyTo: ActorRef[Confirmation]) extends Command
  case class RedirectRoute(route: List[String], replyTo: ActorRef[Confirmation]) extends Command
  case class MoveUnit(toRegion: String, replyTo: ActorRef[Confirmation]) extends Command
  case class AdvanceRoute(pathStatus: String, toRegion: String, replyTo: ActorRef[Confirmation]) extends Command
  case class SetExposed(exposed: Boolean, turn: Int, detectedRegion: Option[String], replyTo: ActorRef[Confirmation]) extends Command
  case class ResetExposed(replyTo: ActorRef[Confirmation]) extends Command
  case class GetState(replyTo: ActorRef[RingBearerState]) extends Command

  // Replies
  sealed trait Confirmation
  case class Accepted(msg: String) extends Confirmation

  // State
  case class RingBearerState(
    trueRegion: String,
    exposed: Boolean,
    route: List[String],
    routeIdx: Int,
    lastDetectedTurn: Option[Int],
    lastDetectedRegion: Option[String],
    movedThisTurn: Boolean = false
  )

  // Events
  sealed trait Event
  case class RouteAssigned(route: List[String]) extends Event
  case class RouteRedirected(route: List[String]) extends Event
  case class Moved(toRegion: String) extends Event
  case class ExposedSet(exposed: Boolean, turn: Int, detectedRegion: Option[String]) extends Event
  case class ExposedReset() extends Event
  case class TurnReset() extends Event

  def apply(initialRegion: String): Behavior[Command] = {
    EventSourcedBehavior[Command, Event, RingBearerState](
      persistenceId = PersistenceId.ofUniqueId("RingBearerSingleton"),
      emptyState = RingBearerState(
        trueRegion = initialRegion,
        exposed = false,
        route = List.empty,
        routeIdx = 0,
        lastDetectedTurn = None,
        lastDetectedRegion = None
      ),
      commandHandler = (state, command) => handleCommand(state, command),
      eventHandler = (state, event) => handleEvent(state, event)
    )
  }

  private def handleCommand(state: RingBearerState, command: Command): ReplyEffect[Event, RingBearerState] = {
    command match {
      case AssignRoute(route, replyTo) =>
        Effect.persist(RouteAssigned(route)).thenReply(replyTo)(_ => Accepted("Route Assigned"))

      case RedirectRoute(route, replyTo) =>
        Effect.persist(RouteRedirected(route)).thenReply(replyTo)(_ => Accepted("Route Redirected"))

      case MoveUnit(toRegion, replyTo) =>
        Effect.persist(Moved(toRegion)).thenReply(replyTo)(_ => Accepted("Moved"))

      case AdvanceRoute(pathStatus, toRegion, replyTo) =>
        if (state.route.isEmpty || state.routeIdx >= state.route.length) {
          Effect.reply(replyTo)(Accepted("No route"))
        } else if (pathStatus == "BLOCKED") {
          Effect.reply(replyTo)(Accepted("Route Blocked"))
        } else {
          Effect.persist(Moved(toRegion)).thenReply(replyTo)(_ => Accepted("Moved"))
        }

      case SetExposed(exposed, turn, detectedRegion, replyTo) =>
        Effect.persist(ExposedSet(exposed, turn, detectedRegion)).thenReply(replyTo)(_ => Accepted("Exposed set"))

      case ResetExposed(replyTo) =>
        Effect.persist(List(ExposedReset(), TurnReset())).thenReply(replyTo)(_ => Accepted("Exposed reset"))

      case GetState(replyTo) =>
        Effect.reply(replyTo)(state)
    }
  }

  private def handleEvent(state: RingBearerState, event: Event): RingBearerState = {
    event match {
      case RouteAssigned(route) => state.copy(route = route, routeIdx = 0)
      case RouteRedirected(route) => state.copy(route = route, routeIdx = 0)
      case Moved(toRegion) => state.copy(trueRegion = toRegion, routeIdx = state.routeIdx + 1, movedThisTurn = true)
      case ExposedSet(exposed, turn, detectedRegion) => 
        if (exposed) {
          state.copy(exposed = true, lastDetectedTurn = Some(turn), lastDetectedRegion = detectedRegion)
        } else {
          state.copy(exposed = false)
        }
      case ExposedReset() => state.copy(exposed = false)
      case TurnReset() => state.copy(movedThisTurn = false)
    }
  }
}
