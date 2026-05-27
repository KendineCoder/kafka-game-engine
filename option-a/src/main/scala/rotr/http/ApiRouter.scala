package rotr.http

import akka.actor.typed.ActorSystem
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import spray.json.DefaultJsonProtocol._
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._

import spray.json.RootJsonFormat

// Simple case classes for requests
case class StartRequest(mode: String)
case class OrderRequest(playerId: String, unitId: String, orderType: String, payload: String, turn: Int)

// Updated ApiRouter with basic SSE and Kafka integration placeholders
import akka.http.scaladsl.model.sse.ServerSentEvent
import scala.concurrent.duration._
import akka.stream.scaladsl.Source
import rotr.kafka.EventProducer
import akka.http.scaladsl.model.headers._
import akka.http.scaladsl.model.HttpMethods._
import org.apache.avro.generic.GenericData
import akka.cluster.sharding.typed.scaladsl.ClusterSharding
import rotr.actors.RingBearerActor
import akka.util.Timeout
import scala.concurrent.Future

object ApiRouter {
  implicit val startRequestFormat: RootJsonFormat[StartRequest] = jsonFormat1(StartRequest)
  implicit val orderRequestFormat: RootJsonFormat[OrderRequest] = jsonFormat5(OrderRequest)

  var submittedOrdersByTurn = scala.collection.mutable.Map[Int, scala.collection.mutable.Set[String]]()


  def normalizePathId(pid: String): String = {
    rotr.models.GameMap.paths.find(pt => s"${pt._1}-to-${pt._2}" == pid || s"${pt._2}-to-${pt._1}" == pid)
      .map(pt => s"${pt._1}-to-${pt._2}")
      .getOrElse(pid)
  }

  def routes(schemaRegistryUrl: String, bootstrapServers: String, allUnits: Map[String, rotr.models.UnitConfig])(implicit system: ActorSystem[_]): Route = {
    import akka.http.scaladsl.marshalling.sse.EventStreamMarshalling._
    
    val corsHeaders = List(
      `Access-Control-Allow-Origin`.*,
      `Access-Control-Allow-Methods`(OPTIONS, POST, GET, PUT, DELETE),
      `Access-Control-Allow-Headers`("Origin", "X-Requested-With", "Content-Type", "Accept", "Authorization")
    )
    
    respondWithHeaders(corsHeaders) {
      options {
        complete("200 OK") // Handle preflight CORS requests
      } ~
      pathPrefix("game") {
        path("start") {
        post {
          entity(as[StartRequest]) { req =>
            complete(s"Game started in mode: ${req.mode}")
          }
        }
      } ~
      path("state") {
        get {
          parameters("side".as[String].?) { sideOpt =>
            val side = sideOpt.getOrElse("FREE_PEOPLES")
            val sharding = ClusterSharding(system)
            implicit val timeout: Timeout = 3.seconds
            val stateF = sharding.entityRefFor(rotr.actors.WorldStateActor.TypeKey, "singleton").ask[rotr.actors.WorldStateActor.WorldStateResponse](ref => rotr.actors.WorldStateActor.GetWorldState(ref))
            onSuccess(stateF) { wsState =>
              onSuccess(sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref))) { rbState =>
                val region = if (side == "SHADOW" && !rbState.exposed) "" else rbState.trueRegion
                complete(s"""{"turn":${wsState.turn},"ring-bearer":{"currentRegion":"$region"}}""")
              }
            }
          }
        }
      }
    } ~
    path("order") {
      post {
        entity(as[OrderRequest]) { req =>
          val sharding = ClusterSharding(system)
          import system.executionContext
          implicit val timeout: Timeout = 3.seconds
          import scala.concurrent.Await
          
          val stateF = sharding.entityRefFor(rotr.actors.WorldStateActor.TypeKey, "singleton").ask[rotr.actors.WorldStateActor.WorldStateResponse](ref => rotr.actors.WorldStateActor.GetWorldState(ref))
          val currentTurn = Await.result(stateF, timeout.duration).turn

          if (req.turn != currentTurn && req.orderType != "END_TURN") {
              complete(akka.http.scaladsl.model.HttpResponse(400, entity = "WRONG_TURN"))
          } else if (req.orderType != "END_TURN") {
              val ordersThisTurn = submittedOrdersByTurn.getOrElseUpdate(currentTurn, scala.collection.mutable.Set[String]())
              val unitConfOpt = allUnits.get(req.unitId)
              val expectedSide = if (req.playerId == "player1") rotr.models.FreePeoples else rotr.models.Shadow
              
              if (ordersThisTurn.contains(req.unitId)) {
                  complete(akka.http.scaladsl.model.HttpResponse(400, entity = "DUPLICATE_UNIT_ORDER"))
              } else if (req.unitId != "ring-bearer" && (unitConfOpt.isEmpty || unitConfOpt.get.side != expectedSide)) {
                  complete(akka.http.scaladsl.model.HttpResponse(400, entity = "NOT_YOUR_UNIT"))
              } else if (req.unitId == "ring-bearer" && req.playerId != "player1") {
                  complete(akka.http.scaladsl.model.HttpResponse(400, entity = "NOT_YOUR_UNIT"))
              } else {
                  val unitStateOpt = if (req.unitId == "ring-bearer") None else Some(Await.result(sharding.entityRefFor(rotr.actors.UnitActor.TypeKey, req.unitId).ask[rotr.actors.UnitActor.UnitStateResponse](ref => rotr.actors.UnitActor.GetState(ref))(3.seconds), 3.seconds))
                  
                  var errorOpt: Option[String] = None
                  var payloadToSave: String = req.payload
                  import spray.json._
                  val payloadStr = req.payload
                  
                  try {
                      req.orderType match {
                          case "ASSIGN_ROUTE" =>
                              val pathIds = try {
                                  payloadStr.parseJson.convertTo[List[String]]
                              } catch {
                                  case _: Throwable => payloadStr.parseJson.asJsObject.fields("pathIds").convertTo[List[String]]
                              }
                              if (!pathIds.forall(pid => rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pid || s"${pt._2}-to-${pt._1}" == pid))) {
                                  errorOpt = Some("INVALID_PATH")
                              } else {
                                  val normalized = pathIds.map(normalizePathId)
                                  payloadToSave = spray.json.JsArray(normalized.map(spray.json.JsString(_)).toVector).compactPrint
                              }
                          case "REDIRECT_UNIT" =>
                              val pathIds = try {
                                  payloadStr.parseJson.convertTo[List[String]]
                              } catch {
                                  case _: Throwable => payloadStr.parseJson.asJsObject.fields("newPathIds").convertTo[List[String]]
                              }
                              if (!pathIds.forall(pid => rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pid || s"${pt._2}-to-${pt._1}" == pid))) {
                                  errorOpt = Some("INVALID_PATH")
                              } else {
                                  val normalized = pathIds.map(normalizePathId)
                                  payloadToSave = spray.json.JsArray(normalized.map(spray.json.JsString(_)).toVector).compactPrint
                              }
                          case "BLOCK_PATH" | "SEARCH_PATH" =>
                               val pathId = payloadStr.replace("\"", "")
                               val pathParts = pathId.split("-to-", 2)
                               val unitRegion = unitStateOpt.get.region
                               val unitAtEndpoint = pathParts.length == 2 && (pathParts(0) == unitRegion || pathParts(1) == unitRegion)
                               system.log.info(s"BLOCK_PATH/SEARCH_PATH validation: unitId=${req.unitId}, pathId=$pathId, unitRegion=$unitRegion, pathParts=${pathParts.mkString(",")}, unitAtEndpoint=$unitAtEndpoint")
                               if (!rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pathId || s"${pt._2}-to-${pt._1}" == pathId)) {
                                   system.log.error(s"INVALID_PATH: pathId=$pathId not found in GameMap.paths")
                                   errorOpt = Some("INVALID_PATH")
                               } else if (!unitAtEndpoint) {
                                   system.log.error(s"UNIT_NOT_ADJACENT: unitRegion=$unitRegion not at endpoint of pathId=$pathId")
                                   errorOpt = Some("UNIT_NOT_ADJACENT")
                               } else {
                                   payloadToSave = s""""${normalizePathId(pathId)}""""
                               }
                          case "MAIA_ABILITY" =>
                              val pathId = payloadStr.replace("\"", "")
                              val maiaPathParts = pathId.split("-to-", 2)
                              val maiaUnitRegion = unitStateOpt.get.region
                              val maiaAtEndpoint = maiaPathParts.length == 2 && (maiaPathParts(0) == maiaUnitRegion || maiaPathParts(1) == maiaUnitRegion)
                              val unitCooldown = unitStateOpt.get.cooldown
                              system.log.info(s"MAIA_ABILITY validation: unitId=${req.unitId}, pathId=$pathId, maiaUnitRegion=$maiaUnitRegion, maiaAtEndpoint=$maiaAtEndpoint, cooldown=$unitCooldown, isengardDestroyed=${rotr.kafka.OrderConsumerState.isengardDestroyed}")
                              if (!rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pathId || s"${pt._2}-to-${pt._1}" == pathId)) {
                                  system.log.error(s"INVALID_PATH: pathId=$pathId not found in GameMap.paths")
                                  errorOpt = Some("INVALID_PATH")
                              } else if (unitCooldown > 0) {
                                  system.log.error(s"ABILITY_ON_COOLDOWN: unitId=${req.unitId} has cooldown=$unitCooldown")
                                  errorOpt = Some("ABILITY_ON_COOLDOWN")
                              } else if (!maiaAtEndpoint) {
                                  system.log.error(s"UNIT_NOT_ADJACENT: maiaUnitRegion=$maiaUnitRegion not at endpoint of pathId=$pathId")
                                  errorOpt = Some("UNIT_NOT_ADJACENT")
                              } else if (unitConfOpt.get.id == "saruman" && rotr.kafka.OrderConsumerState.isengardDestroyed) {
                                  system.log.error(s"MAIA_DISABLED: Saruman ability disabled because Isengard is destroyed")
                                  errorOpt = Some("MAIA_DISABLED")
                              } else {
                                  payloadToSave = s""""${normalizePathId(pathId)}""""
                              }
                          case "ATTACK_REGION" =>
                              val targetRegion = payloadStr.replace("\"", "")
                              val currentRegion = unitStateOpt.get.region
                              val adjacent = rotr.models.GameMap.adjacencyList.getOrElse(currentRegion, List.empty).contains(targetRegion)
                              if (!adjacent) {
                                  errorOpt = Some("UNIT_NOT_ADJACENT")
                              }
                          case "DESTROY_RING" =>
                              val rbState = Await.result(sharding.entityRefFor(rotr.actors.RingBearerActor.TypeKey, "singleton").ask[rotr.actors.RingBearerActor.RingBearerState](ref => rotr.actors.RingBearerActor.GetState(ref))(3.seconds), 3.seconds)
                              if (rbState.trueRegion != "mount-doom") {
                                  errorOpt = Some("DESTROY_CONDITION_NOT_MET")
                              }
                          case _ =>
                      }
                  } catch { case _: Throwable => errorOpt = Some("INVALID_TARGET") }
                  
                  if (errorOpt.isDefined) {
                      complete(akka.http.scaladsl.model.HttpResponse(400, entity = errorOpt.get))
                  } else {
                      ordersThisTurn += req.unitId
                      val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "OrderSubmitted", "fields": [
                        {"name": "playerId", "type": "string"},
                        {"name": "unitId", "type": "string"},
                        {"name": "orderType", "type": "string"},
                        {"name": "payload", "type": "bytes"},
                        {"name": "turn", "type": "int"},
                        {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                      ]}"""
                      val record = new GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
                      record.put("playerId", req.playerId)
                      record.put("unitId", req.unitId)
                      record.put("orderType", req.orderType)
                      record.put("payload", java.nio.ByteBuffer.wrap(payloadToSave.getBytes("UTF-8")))
                      record.put("turn", req.turn)
                      record.put("timestamp", System.currentTimeMillis())
                      EventProducer.publish("game.orders.validated", "SYSTEM_TURN_SYNC", record)
                      complete("202 Accepted")
                  }
              }
          } else {
              val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "OrderSubmitted", "fields": [
                {"name": "playerId", "type": "string"},
                {"name": "unitId", "type": "string"},
                {"name": "orderType", "type": "string"},
                {"name": "payload", "type": "bytes"},
                {"name": "turn", "type": "int"},
                {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
              ]}"""
              val record = new GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
              record.put("playerId", req.playerId)
              record.put("unitId", req.unitId)
              record.put("orderType", req.orderType)
              record.put("payload", java.nio.ByteBuffer.wrap(req.payload.getBytes("UTF-8")))
              record.put("turn", req.turn)
              record.put("timestamp", System.currentTimeMillis())
              EventProducer.publish("game.orders.validated", "SYSTEM_TURN_SYNC", record)
              complete("202 Accepted")
          }
        }
      }
    } ~
    pathPrefix("orders") {
      path("available") {
        get {
          parameters("unitId".as[String], "playerId".as[String]) { (unitId, playerId) =>
            val sharding = ClusterSharding(system)
            import system.executionContext
            implicit val timeout: Timeout = 3.seconds
            import scala.concurrent.Await
            
            val stateF = sharding.entityRefFor(rotr.actors.WorldStateActor.TypeKey, "singleton").ask[rotr.actors.WorldStateActor.WorldStateResponse](ref => rotr.actors.WorldStateActor.GetWorldState(ref))
            val currentTurn = Await.result(stateF, timeout.duration).turn
            
            val ordersThisTurn = submittedOrdersByTurn.getOrElse(currentTurn, scala.collection.mutable.Set[String]())
            val unitConfOpt = allUnits.get(unitId)
            
            val expectedSide = if (playerId == "player1") rotr.models.FreePeoples else rotr.models.Shadow
            if (unitConfOpt.isEmpty || unitConfOpt.get.side != expectedSide) {
                complete("[]")
            } else if (ordersThisTurn.contains(unitId)) {
                complete("[]")
            } else {
                val conf = unitConfOpt.get
                val baseOrders = scala.collection.mutable.ListBuffer("ASSIGN_ROUTE", "REDIRECT_UNIT")
                if (conf.unitClass == "RingBearer") baseOrders += "DESTROY_RING"
                if (conf.maia) baseOrders += "MAIA_ABILITY"
                if (conf.unitClass == "Nazgul") {
                    baseOrders += "BLOCK_PATH"
                    baseOrders += "SEARCH_PATH"
                    baseOrders += "DEPLOY_NAZGUL"
                }
                baseOrders += "ATTACK_REGION"
                baseOrders += "REINFORCE_REGION"
                if (conf.unitClass == "GondorArmy") baseOrders += "FORTIFY_REGION"
                
                import spray.json._
                complete(baseOrders.toList.toJson.compactPrint)
            }
          }
        }
      }
    } ~
    path("unit" / "state") {
      get {
        parameters("unitId".as[String]) { unitId =>
          val sharding = ClusterSharding(system)
          implicit val timeout: Timeout = 3.seconds
          import scala.concurrent.Await
          val unitStateResp = Await.result(
            sharding.entityRefFor(rotr.actors.UnitActor.TypeKey, unitId)
              .ask[rotr.actors.UnitActor.UnitStateResponse](ref => rotr.actors.UnitActor.GetState(ref))(3.seconds),
            3.seconds
          )
          val region = unitStateResp.region
          val adjacentPaths = rotr.models.GameMap.paths.flatMap { case (a, b) =>
            if (a == region) List(s"$a-to-$b")
            else if (b == region) List(s"$a-to-$b")
            else List.empty
          }
          import spray.json._
          complete(s"""{"unitId":"$unitId","region":"$region","status":"${unitStateResp.status}","adjacentPaths":${adjacentPaths.toJson.compactPrint}}""")
        }
      }
    } ~
    pathPrefix("analysis") {
      path("routes") {
        get {
          implicit val timeout: Timeout = 3.seconds
          import system.executionContext
          import akka.actor.typed.scaladsl.AskPattern._
          val analysisProxy = akka.cluster.typed.ClusterSingleton(system).init(
              akka.cluster.typed.SingletonActor(rotr.actors.AnalysisActor(), "AnalysisActor")
          )
          val f = analysisProxy.ask(ref => rotr.actors.AnalysisActor.GetRouteRisk(ref))
          onSuccess(f) { res =>
              val scores = res.routes.map { r =>
                  s"""{"name": "${r.name}", "riskScore": ${r.riskScore}}"""
              }
              complete(s"""{ "routes": [ ${scores.mkString(",")} ] }""")
          }
        }
      } ~
      path("intercept") {
        get {
          implicit val timeout: Timeout = 3.seconds
          import system.executionContext
          import akka.actor.typed.scaladsl.AskPattern._
          val analysisProxy = akka.cluster.typed.ClusterSingleton(system).init(
              akka.cluster.typed.SingletonActor(rotr.actors.AnalysisActor(), "AnalysisActor")
          )
          val f = analysisProxy.ask(ref => rotr.actors.AnalysisActor.GetInterception(ref))
          onSuccess(f) { res =>
              val intercepts = res.intercepts.map { p =>
                  s"""{"nazgul": "${p.nazgul}", "route": "${p.route}", "interceptWindow": ${p.interceptWindow}, "score": ${p.score}}"""
              }
              complete(s"""{ "intercepts": [ ${intercepts.mkString(",")} ] }""")
          }
        }
      }
    } ~
      path("events") {
        get {
          parameters("side".as[String].?) { sideOpt =>
            val side = sideOpt.getOrElse("FREE_PEOPLES")
            
            import akka.kafka.ConsumerSettings
            import akka.kafka.Subscriptions
            import akka.kafka.scaladsl.Consumer
            import org.apache.kafka.common.serialization.StringDeserializer
            import io.confluent.kafka.serializers.KafkaAvroDeserializer
            import org.apache.avro.generic.GenericRecord

            val deserializer = new KafkaAvroDeserializer()
            deserializer.configure(
              java.util.Collections.singletonMap("schema.registry.url", schemaRegistryUrl),
              false
            )

            val consumerSettings = ConsumerSettings(system, new StringDeserializer, deserializer.asInstanceOf[org.apache.kafka.common.serialization.Deserializer[GenericRecord]])
              .withBootstrapServers(bootstrapServers)
              .withGroupId(java.util.UUID.randomUUID().toString)
              .withProperty(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")

            val topics = if (side == "SHADOW") {
              List("game.broadcast", "game.ring.detection")
            } else {
              List("game.broadcast", "game.ring.position")
            }

            val events = Consumer.plainSource(consumerSettings, Subscriptions.topics(topics: _*))
              .map { msg =>
                val record = msg.value()
                var jsonStr = record.toString
                
                 if (msg.key() == "WorldStateSnapshot") {
                    val turnVal = record.get("turn").asInstanceOf[Int]
                    val rbRec = record.get("ringBearer").asInstanceOf[GenericRecord]
                    val trueRegionVal = rbRec.get("trueRegion").toString
                    val exposedVal = rbRec.get("exposed").asInstanceOf[Boolean]
                    
                    val region = if (side == "SHADOW" && !exposedVal) "" else trueRegionVal
                    jsonStr = s"""{"type":"WorldStateSnapshot", "turn": $turnVal, "data": {"turn": $turnVal, "ringBearer": {"trueRegion": "$region", "exposed": $exposedVal}}}"""
                 } else if (msg.key() == "GameOver") {
                    jsonStr = s"""{"type":"GameOver", "winner": "${record.get("winner")}", "cause": "${record.get("cause")}"}"""
                 } else if (msg.key() == "RegionControlChanged") {
                     val sideClass = if (record.get("controlledBy").toString == "FREE_PEOPLES") "free-peoples" else "shadow"
                     jsonStr = s"""{"type":"RegionCaptured", "region": "${record.get("regionId")}", "newClass": "$sideClass"}"""
                 } else if (msg.key() == "BattleResolved") {
                     jsonStr = s"""{"type":"BattleResolved", "region": "${record.get("regionId")}", "attackerWon": ${record.get("attackerWon")}, "attackerStrength": ${record.get("attackerStrength")}, "defenderStrength": ${record.get("defenderStrength")}}"""
                 } else if (msg.key() == "UnitMoved") {
                     val uId = record.get("unitId").toString
                     val toReg = if (record.getSchema.getField("toRegion") != null) record.get("toRegion").toString else if (record.getSchema.getField("to") != null) record.get("to").toString else ""
                     if (side == "SHADOW" && allUnits.get(uId).exists(_.unitClass == "RingBearer")) {
                         jsonStr = s"""{"type":"noop"}"""
                     } else {
                         jsonStr = s"""{"type":"UnitMoved", "unitId": "$uId", "region": "$toReg"}"""
                     }
                 } else if (msg.key() == "RingBearerSpotted") {
                    if (side == "FREE_PEOPLES") {
                        jsonStr = s"""{"type":"noop"}"""
                    } else {
                        jsonStr = s"""{"type":"RingBearerSpotted", "regionId": "${record.get("regionId")}"}"""
                    }
                } else if (msg.key() == "RingBearerDetected") {
                    if (side == "FREE_PEOPLES") {
                        jsonStr = s"""{"type":"noop"}"""
                    } else {
                        jsonStr = s"""{"type":"RingBearerDetected", "regionId": "${record.get("regionId")}"}"""
                    }
                } else if (msg.key() == "PathStatusChanged") {
                    val pathId = record.get("pathId").toString
                    val status = record.get("status").toString
                    jsonStr = s"""{"type":"PathStatusChanged", "pathId": "$pathId", "status": "$status"}"""
                } else if (msg.key() == "RouteBlocked") {
                    val pathId = try { record.get("pathId").toString } catch { case _: Throwable => "" }
                    val uId   = try { record.get("unitId").toString } catch { case _: Throwable => "" }
                    jsonStr = s"""{"type":"RouteBlocked", "unitId": "$uId", "pathId": "$pathId"}"""
                }
                ServerSentEvent(jsonStr)
              }.keepAlive(1.second, () => ServerSentEvent.heartbeat)
  
            complete(events)
          }
        }
      } ~
    path("health") {
      get {
        complete("200 OK")
      }
    }
    } // Closes respondWithHeaders
  }
}
