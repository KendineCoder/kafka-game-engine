package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}
import rotr.models.UnitConfig

object UnitActor {
  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("UnitActor")

  // Commands
  sealed trait Command
  case class AssignRoute(route: List[String], replyTo: ActorRef[Confirmation]) extends Command
  case class RedirectRoute(route: List[String], replyTo: ActorRef[Confirmation]) extends Command
  case class MoveUnit(toRegion: String, replyTo: ActorRef[Confirmation]) extends Command
  case class ApplyDamage(damage: Int, replyTo: ActorRef[Confirmation]) extends Command
  case class HealUnit(amount: Int, replyTo: ActorRef[Confirmation]) extends Command
  case class SetCooldown(turns: Int, replyTo: ActorRef[Confirmation]) extends Command
  case class DecrementTimers(replyTo: ActorRef[Confirmation]) extends Command
  case class AdvanceRoute(pathStatus: String, toRegion: String, replyTo: ActorRef[Confirmation]) extends Command
  case class GetState(replyTo: ActorRef[UnitStateResponse]) extends Command

  // Replies
  sealed trait Confirmation
  case class Accepted(msg: String) extends Confirmation
  case class Rejected(reason: String) extends Confirmation
  case class RouteRejected() extends Confirmation
  case class RouteBlocked() extends Confirmation
  case class RouteComplete() extends Confirmation
  case class UnitStateResponse(
    id: String,
    region: String,
    strength: Int,
    status: String,
    respawnTurns: Int,
    route: List[String],
    routeIdx: Int,
    cooldown: Int
  )

  // Events
  sealed trait Event
  case class RouteAssigned(route: List[String]) extends Event
  case class RouteRedirected(route: List[String]) extends Event
  case class UnitMoved(from: String, to: String) extends Event
  case class UnitDamaged(newStrength: Int) extends Event
  case class UnitHealed(newStrength: Int) extends Event
  case class UnitDestroyed() extends Event
  case class UnitRespawning(turns: Int) extends Event
  case class UnitRespawned(homeRegion: String, maxStrength: Int) extends Event
  case class CooldownSet(turns: Int) extends Event
  case class CooldownDecremented() extends Event
  case class RespawnDecremented() extends Event

  // State
  case class State(
    id: String,
    region: String,
    strength: Int,
    status: String = "ACTIVE",
    respawnTurns: Int = 0,
    route: List[String] = List.empty,
    routeIdx: Int = 0,
    cooldown: Int = 0
  )

  def apply(unitId: String, config: UnitConfig): Behavior[Command] = {
    // Ring bearer region is technically "" for public, but this actor holds trueRegion for now.
    // Wait, the PDF says: "UnitActor Shard key: unit id... region: always "" for ring-bearer".
    // RingBearer true region is held by RingBearerActor. So UnitActor state for ring-bearer should just be "".
    val initialRegion = if (config.unitClass == "RingBearer") "" else config.startRegion

    EventSourcedBehavior[Command, Event, State](
      persistenceId = PersistenceId(TypeKey.name, unitId),
      emptyState = State(id = unitId, region = initialRegion, strength = config.strength),
      commandHandler = (state, command) => handleCommand(state, command, config),
      eventHandler = (state, event) => handleEvent(state, event)
    )
  }

  private def handleCommand(state: State, command: Command, config: UnitConfig): ReplyEffect[Event, State] = {
    if (state.status == "DESTROYED" && !command.isInstanceOf[GetState]) {
      return Effect.reply(command.asInstanceOf[{def replyTo: ActorRef[Confirmation]}].replyTo)(Rejected("Unit is destroyed"))
    }
    
    if (state.status == "RESPAWNING" && !command.isInstanceOf[DecrementTimers] && !command.isInstanceOf[GetState]) {
      return Effect.reply(command.asInstanceOf[{def replyTo: ActorRef[Confirmation]}].replyTo)(Rejected("Unit is respawning"))
    }

    command match {
      case AssignRoute(route, replyTo) =>
        Effect.persist(RouteAssigned(route)).thenReply(replyTo)(_ => Accepted("Route Assigned"))

      case RedirectRoute(route, replyTo) =>
        Effect.persist(RouteRedirected(route)).thenReply(replyTo)(_ => Accepted("Route Redirected"))

      case MoveUnit(toRegion, replyTo) =>
        // RingBearer actor manages its own move for the map, but we still track its route progress here.
        val targetRegion = if (config.unitClass == "RingBearer") "" else toRegion
        Effect.persist(UnitMoved(state.region, targetRegion)).thenReply(replyTo)(_ => Accepted("Moved"))

      case AdvanceRoute(pathStatus, toRegion, replyTo) =>
        if (state.route.isEmpty || state.routeIdx >= state.route.length) {
          Effect.reply(replyTo)(RouteRejected())
        } else if (pathStatus == "BLOCKED") {
          Effect.reply(replyTo)(RouteBlocked())
        } else {
          val targetRegion = if (config.unitClass == "RingBearer") "" else toRegion
          val isLast = state.routeIdx == state.route.length - 1
          Effect.persist(UnitMoved(state.region, targetRegion)).thenReply(replyTo)(_ => if (isLast) RouteComplete() else Accepted("Moved"))
        }

      case ApplyDamage(damage, replyTo) =>
        val raw = state.strength - damage
        val newStr = if (config.indestructible) math.max(1, raw) else raw
        
        if (newStr <= 0 && !config.indestructible) {
          if (config.respawns) {
            Effect.persist(UnitRespawning(config.respawnTurns)).thenReply(replyTo)(_ => Accepted("Respawning"))
          } else {
            Effect.persist(UnitDestroyed()).thenReply(replyTo)(_ => Accepted("Destroyed"))
          }
        } else {
          Effect.persist(UnitDamaged(newStr)).thenReply(replyTo)(_ => Accepted(s"Damaged to $newStr"))
        }

      case HealUnit(amount, replyTo) =>
        val newStr = math.min(config.strength, state.strength + amount)
        Effect.persist(UnitHealed(newStr)).thenReply(replyTo)(_ => Accepted(s"Healed to $newStr"))

      case SetCooldown(turns, replyTo) =>
        Effect.persist(CooldownSet(turns)).thenReply(replyTo)(_ => Accepted("Cooldown set"))

      case DecrementTimers(replyTo) =>
        val events = scala.collection.mutable.ListBuffer[Event]()
        if (state.cooldown > 0) events += CooldownDecremented()
        if (state.status == "RESPAWNING") {
          if (state.respawnTurns > 1) {
            events += RespawnDecremented()
          } else {
            events += UnitRespawned(config.startRegion, config.strength)
          }
        }
        Effect.persist(events.toList).thenReply(replyTo)(_ => Accepted("Timers decremented"))

      case GetState(replyTo) =>
        Effect.reply(replyTo)(UnitStateResponse(
          state.id, state.region, state.strength, state.status, state.respawnTurns, state.route, state.routeIdx, state.cooldown
        ))
    }
  }

  private def handleEvent(state: State, event: Event): State = {
    event match {
      case RouteAssigned(r) => state.copy(route = r, routeIdx = 0)
      case RouteRedirected(r) => state.copy(route = r, routeIdx = 0)
      case UnitMoved(_, to) => state.copy(region = to, routeIdx = state.routeIdx + 1)
      case UnitDamaged(str) => state.copy(strength = str)
      case UnitHealed(str) => state.copy(strength = str)
      case UnitDestroyed() => state.copy(strength = 0, status = "DESTROYED", region = "", route = List.empty)
      case UnitRespawning(turns) => state.copy(strength = 0, status = "RESPAWNING", respawnTurns = turns, region = "", route = List.empty)
      case UnitRespawned(home, str) => state.copy(status = "ACTIVE", respawnTurns = 0, region = home, strength = str)
      case CooldownSet(turns) => state.copy(cooldown = turns)
      case CooldownDecremented() => state.copy(cooldown = state.cooldown - 1)
      case RespawnDecremented() => state.copy(respawnTurns = state.respawnTurns - 1)
    }
  }
}
