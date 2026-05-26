package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import scala.concurrent.duration._

object GameSessionActor {

  // Commands
  sealed trait Command
  private case object Tick extends Command
  case class StartGame(replyTo: ActorRef[Confirmation]) extends Command
  case class EndGame(winner: String, cause: String) extends Command

  // Replies
  sealed trait Confirmation
  case class Accepted(msg: String) extends Confirmation

  def apply(worldStateActor: ActorRef[WorldStateActor.Command]): Behavior[Command] = Behaviors.setup { context =>
    Behaviors.withTimers { timers =>
      
      def running(turn: Int): Behavior[Command] = Behaviors.receiveMessage {
        case Tick =>
          val currentTurn = turn + 1
          context.log.info(s"Turn $currentTurn started!")
          // Notify WorldStateActor to process turn
          worldStateActor ! WorldStateActor.ProcessTurn(currentTurn, context.system.ignoreRef)
          running(currentTurn)

        case EndGame(winner, cause) =>
          context.log.info(s"Game Over! Winner: $winner. Cause: $cause")
          timers.cancelAll()
          Behaviors.stopped

        case StartGame(_) =>
          Behaviors.same
      }

      Behaviors.receiveMessage {
        case StartGame(replyTo) =>
          replyTo ! Accepted("Game Started")
          timers.startTimerWithFixedDelay(Tick, 60.seconds)
          running(0)

        case _ => Behaviors.unhandled
      }
    }
  }
}
