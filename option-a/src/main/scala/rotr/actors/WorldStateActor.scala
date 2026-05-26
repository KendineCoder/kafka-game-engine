package rotr.actors

import akka.actor.typed.{ActorRef, Behavior}
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}

import akka.cluster.sharding.typed.scaladsl.EntityTypeKey

object WorldStateActor {
  val TypeKey: EntityTypeKey[Command] = EntityTypeKey[Command]("WorldStateActor")

  // Commands
  sealed trait Command
  case class ProcessTurn(turn: Int, replyTo: ActorRef[Confirmation]) extends Command
  case class GetWorldState(replyTo: ActorRef[WorldStateResponse]) extends Command
  case class DestroyRing(replyTo: ActorRef[Confirmation]) extends Command

  // Replies
  sealed trait Confirmation
  case class TurnProcessed(turn: Int) extends Confirmation
  case class WorldStateResponse(turn: Int, /* other data */ snapshot: String)

  // Events
  sealed trait Event
  case class TurnCompleted(turn: Int) extends Event
  case class GameOver(winner: String, cause: String) extends Event
  case class DestroyRingSubmitted() extends Event

  // State
  case class State(currentTurn: Int, gameOverPublished: Boolean = false, destroyRingSubmittedThisTurn: Boolean = false)

  def apply(): Behavior[Command] = Behaviors.setup { ctx =>
    EventSourcedBehavior[Command, Event, State](
      persistenceId = PersistenceId.ofUniqueId("WorldStateSingleton"),
      emptyState = State(currentTurn = 0),
      commandHandler = (state, command) => handleCommand(ctx, state, command),
      eventHandler = (state, event) => handleEvent(state, event)
    )
  }

  private def handleCommand(ctx: akka.actor.typed.scaladsl.ActorContext[Command], state: State, command: Command): ReplyEffect[Event, State] = {
    command match {
      case ProcessTurn(_, replyTo) =>
        val turn = state.currentTurn + 1
        import scala.concurrent.Await
        import scala.concurrent.duration._
        import akka.util.Timeout
        import akka.cluster.sharding.typed.scaladsl.ClusterSharding
        import scala.concurrent.Future
        implicit val ec: scala.concurrent.ExecutionContext = ctx.system.executionContext

        if (state.gameOverPublished) {
          return Effect.reply(replyTo)(TurnProcessed(turn))
        }

        val sharding = ClusterSharding(ctx.system)
        implicit val timeout: Timeout = 3.seconds

        val rbStateF = sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref))
        val rbState = Await.result(rbStateF, 3.seconds)

        val configPath = sys.env.getOrElse("CONFIG_DIR", "/app/config")
        val config = com.typesafe.config.ConfigFactory.parseFile(new java.io.File(s"$configPath/units.conf"))
        val allUnits = rotr.models.UnitConfig.loadAll(config)
        val shadowUnits = allUnits.values.filter(_.side == rotr.models.Shadow)

        val shadowStatesF = Future.sequence(shadowUnits.toList.map { u =>
          sharding.entityRefFor(UnitActor.TypeKey, u.id).ask(ref => UnitActor.GetState(ref)).map(st => (u, st))
        })
        val shadowStates = Await.result(shadowStatesF, 3.seconds)

        var isExposed = rbState.exposed
        if (turn >= 4) {
           val sauronActiveInMordor = shadowStates.exists { case (uConf, uState) =>
             uConf.unitClass == "Maia" && uConf.side == rotr.models.Shadow && uConf.indestructible && uState.status == "ACTIVE" && uState.region == "mordor"
           }
           val rangeBonus = if (sauronActiveInMordor) 1 else 0

           val nazguls = shadowStates.filter(s => s._1.unitClass == "Nazgul" || s._1.unitClass == "WitchKing")
           val detectedBy = nazguls.find { case (uConf, uState) =>
             rotr.models.GameMap.distance(uState.region, rbState.trueRegion) <= (uConf.detectionRange + rangeBonus)
           }
           if (detectedBy.isDefined) isExposed = true

           if (rbState.movedThisTurn && rbState.route.nonEmpty && rbState.routeIdx > 0 && rbState.routeIdx <= rbState.route.size) {
             val pathCrossed = rbState.route(rbState.routeIdx - 1)
             val pathState = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathCrossed).ask(ref => PathActor.GetState(ref)), 3.seconds)
             val effectiveSurv = pathState.surveillanceLevel
             if (effectiveSurv >= 1) isExposed = true
           }
        }

        if (isExposed && !rbState.exposed) {
           sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.SetExposed(true, turn, Some(rbState.trueRegion), ctx.system.ignoreRef)
        }

        val isRbInMountDoom = rbState.trueRegion == "mount-doom"
        val noShadowInMountDoom = !shadowStates.exists(_._2.region == "mount-doom")
        val nazgulInSameRegion = shadowStates.exists { case (uConf, uState) =>
           (uConf.unitClass == "Nazgul" || uConf.unitClass == "WitchKing") && uState.region == rbState.trueRegion
        }

        var gameOverMsg: Option[GameOver] = None

        if (isRbInMountDoom && state.destroyRingSubmittedThisTurn && noShadowInMountDoom) {
           gameOverMsg = Some(GameOver("FREE_PEOPLES", "Ring Destroyed"))
        } else if (nazgulInSameRegion && isExposed) {
           gameOverMsg = Some(GameOver("SHADOW", "Ring Bearer Captured or Exposed"))
        } else if (turn >= 40) {
           gameOverMsg = Some(GameOver("DRAW", "40 Turns Reached"))
        }

        import org.apache.avro.generic.GenericData
        import org.apache.avro.Schema

        if (gameOverMsg.isDefined) {
           val go = gameOverMsg.get
           val schemaStr = """{"type":"record","name":"GameOver","fields":[{"name":"winner","type":"string"},{"name":"cause","type":"string"}]}"""
           val schema = new Schema.Parser().parse(schemaStr)
           val record = new GenericData.Record(schema)
           record.put("winner", go.winner)
           record.put("cause", go.cause)
           rotr.kafka.EventProducer.publish("game.broadcast", "GameOver", record)(ctx.system)

           Effect.persist(List(TurnCompleted(turn), go)).thenRun { newState: State =>
              sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.ResetExposed(ctx.system.ignoreRef)
           }.thenReply(replyTo)(_ => TurnProcessed(turn))
        } else {
           val schemaStr = """{"type":"record","name":"WorldStateSnapshot","fields":[{"name":"turn","type":"int"},{"name":"ringBearer","type":{"type":"record","name":"RB","fields":[{"name":"trueRegion","type":"string"},{"name":"exposed","type":"boolean"}]}}]}"""
           val schema = new Schema.Parser().parse(schemaStr)
           val rbSchema = schema.getField("ringBearer").schema()
           
           val record = new GenericData.Record(schema)
           record.put("turn", turn)
           val rbRec = new GenericData.Record(rbSchema)
           rbRec.put("trueRegion", rbState.trueRegion)
           rbRec.put("exposed", isExposed)
           record.put("ringBearer", rbRec)

           rotr.kafka.EventProducer.publish("game.broadcast", "WorldStateSnapshot", record)(ctx.system)

           Effect.persist(TurnCompleted(turn)).thenRun { newState: State =>
              sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.ResetExposed(ctx.system.ignoreRef)
           }.thenReply(replyTo)(_ => TurnProcessed(turn))
        }

      case GetWorldState(replyTo) =>
        Effect.reply(replyTo)(WorldStateResponse(state.currentTurn, "snapshot data"))

      case DestroyRing(replyTo) =>
        Effect.persist(DestroyRingSubmitted()).thenReply(replyTo)(_ => TurnProcessed(state.currentTurn))
    }
  }

  private def handleEvent(state: State, event: Event): State = {
    event match {
      case TurnCompleted(turn) => state.copy(currentTurn = turn, destroyRingSubmittedThisTurn = false)
      case GameOver(winner, cause) => state.copy(gameOverPublished = true)
      case DestroyRingSubmitted() => state.copy(destroyRingSubmittedThisTurn = true)
    }
  }
}
