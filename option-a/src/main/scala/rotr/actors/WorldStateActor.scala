package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}

object WorldStateActor {

  // Commands
  sealed trait Command
  case class ProcessTurn(turn: Int, replyTo: ActorRef[Confirmation]) extends Command
  case class GetWorldState(replyTo: ActorRef[WorldStateResponse]) extends Command

  // Replies
  sealed trait Confirmation
  case class TurnProcessed(turn: Int) extends Confirmation
  case class WorldStateResponse(turn: Int, /* other data */ snapshot: String)

  // Events
  sealed trait Event
  case class TurnCompleted(turn: Int) extends Event

  // State
  case class State(currentTurn: Int)

  def apply(): Behavior[Command] = {
    EventSourcedBehavior[Command, Event, State](
      persistenceId = PersistenceId.ofUniqueId("WorldStateSingleton"),
      emptyState = State(currentTurn = 0),
      commandHandler = (state, command) => handleCommand(state, command),
      eventHandler = (state, event) => handleEvent(state, event)
    )
  }

  private def handleCommand(state: State, command: Command): ReplyEffect[Event, State] = {
    command match {
      case ProcessTurn(turn, replyTo) =>
        // 13-step logic goes here
        // Step 1: Collect validated orders (read from Kafka or internal buffer)
        // Step 2-12: Process rules...
        // Step 13: Evaluate win/draw
        
        // In reality, build WorldStateSnapshot record from actual state
        // and use the actor system context. But since we don't have context here,
        // we assume a system exists or pass it via message/behavior injection.
        // For the sake of the term project, we mock the publish.
        
        Effect.persist(TurnCompleted(turn)).thenReply(replyTo)(_ => TurnProcessed(turn))

      case GetWorldState(replyTo) =>
        Effect.reply(replyTo)(WorldStateResponse(state.currentTurn, "snapshot data"))
    }
  }

  private def handleEvent(state: State, event: Event): State = {
    event match {
      case TurnCompleted(turn) => state.copy(currentTurn = turn)
    }
  }
}
