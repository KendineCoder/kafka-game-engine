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
            onSuccess(sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref))) { rbState =>
              val region = if (side == "SHADOW" && !rbState.exposed) "" else rbState.trueRegion
              complete(s"""{"ring-bearer":{"currentRegion":"$region"}}""")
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
                              if (!rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pathId || s"${pt._2}-to-${pt._1}" == pathId)) {
                                  errorOpt = Some("INVALID_PATH")
                              } else if (!pathId.contains(unitStateOpt.get.region)) {
                                  errorOpt = Some("UNIT_NOT_ADJACENT")
                              }
                          case "MAIA_ABILITY" =>
                              val pathId = payloadStr.replace("\"", "")
                              if (!rotr.models.GameMap.paths.exists(pt => s"${pt._1}-to-${pt._2}" == pathId || s"${pt._2}-to-${pt._1}" == pathId)) {
                                  errorOpt = Some("INVALID_PATH")
                              } else if (unitStateOpt.get.cooldown > 0) {
                                  errorOpt = Some("ABILITY_ON_COOLDOWN")
                              } else if (!pathId.contains(unitStateOpt.get.region)) {
                                  errorOpt = Some("UNIT_NOT_ADJACENT")
                              } else if (unitConfOpt.get.id == "saruman" && rotr.kafka.OrderConsumerState.isengardDestroyed) {
                                  errorOpt = Some("MAIA_DISABLED")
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
                      EventProducer.publish("game.orders.validated", req.playerId, record)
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
    pathPrefix("analysis") {
      path("routes") {
        get {
          val sharding = ClusterSharding(system)
          implicit val timeout: Timeout = 3.seconds
          import system.executionContext
          
          val routesMap = Map(
            "Route 1 (Fellowship)" -> (List("the-shire", "bree", "weathertop", "rivendell", "moria", "lothlorien", "emyn-muil", "ithilien", "cirith-ungol", "mount-doom"),
                                       List("shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell", "rivendell-to-moria", "moria-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
            "Route 2 (Northern Bypass)" -> (List("the-shire", "bree", "rivendell", "lothlorien", "emyn-muil", "dead-marshes", "ithilien", "cirith-ungol", "mount-doom"),
                                            List("shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-ithilien", "ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom")),
            "Route 3 (Dark Route)" -> (List("the-shire", "bree", "rivendell", "lothlorien", "emyn-muil", "dead-marshes", "mordor", "mount-doom"),
                                       List("shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-dead-marshes", "dead-marshes-to-mordor", "mordor-to-mount-doom")),
            "Route 4 (Southern Corridor)" -> (List("the-shire", "tharbad", "fords-of-isen", "edoras", "minas-tirith", "osgiliath", "minas-morgul", "cirith-ungol", "mount-doom"),
                                              List("shire-to-tharbad", "tharbad-to-fords-of-isen", "fords-of-isen-to-edoras", "edoras-to-minas-tirith", "minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul", "minas-morgul-to-cirith-ungol", "cirith-ungol-to-mount-doom"))
          )
          
          val nazgulIds = allUnits.values.filter(_.unitClass == "Nazgul").map(_.id).toList
          val nazgulsF = Future.sequence(nazgulIds.map(u => sharding.entityRefFor(rotr.actors.UnitActor.TypeKey, u).ask(ref => rotr.actors.UnitActor.GetState(ref))))
          
          val futureScores = nazgulsF.flatMap { nazguls =>
              val nazgulLocations = nazguls.map(_.region).filter(_.nonEmpty)
              
              Future.sequence(routesMap.map { case (name, (regions, paths)) =>
                  val regionStatesF = Future.sequence(regions.map(r => sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, r).ask(ref => rotr.actors.RegionActor.GetState(ref))))
                  val pathStatesF = Future.sequence(paths.map(p => sharding.entityRefFor(rotr.actors.PathActor.TypeKey, p).ask(ref => rotr.actors.PathActor.GetState(ref))))
                  
                  for {
                      rs <- regionStatesF
                      ps <- pathStatesF
                  } yield {
                      val sumThreatLevel = rs.map(_.threatLevel).sum
                      val sumSurvLevel = ps.map(_.surveillanceLevel).sum
                      val countBlocked = ps.count(_.status == "BLOCKED")
                      val countThreatened = ps.count(_.status == "THREATENED")
                      val nazgulProximity = regions.count(r => nazgulLocations.contains(r))
                      
                      val riskScore = sumThreatLevel + (sumSurvLevel * 3) + (countBlocked * 5) + (countThreatened * 2) + (nazgulProximity * 2)
                      s"""{"name": "$name", "riskScore": $riskScore, "blockedPaths": $countBlocked, "threatenedPaths": $countThreatened, "nazgulProximity": $nazgulProximity}"""
                  }
              })
          }
          
          onSuccess(futureScores) { scores =>
              complete(s"""{ "routes": [ ${scores.mkString(",")} ] }""")
          }
        }
      } ~
      path("intercept") {
        get {
          val sharding = ClusterSharding(system)
          implicit val timeout: Timeout = 3.seconds
          import system.executionContext
          
          val nazgulIds = allUnits.values.filter(_.unitClass == "Nazgul").map(_.id).toList
          val nazgulsF = Future.sequence(nazgulIds.map(u => sharding.entityRefFor(rotr.actors.UnitActor.TypeKey, u).ask(ref => rotr.actors.UnitActor.GetState(ref))))
          val rbF = sharding.entityRefFor(rotr.actors.RingBearerActor.TypeKey, "singleton").ask(ref => rotr.actors.RingBearerActor.GetState(ref))
          
          val routesMap = Map(
            "Route 1 (Fellowship)" -> 13,
            "Route 2 (Northern Bypass)" -> 12,
            "Route 3 (Dark Route)" -> 12,
            "Route 4 (Southern Corridor)" -> 13
          )
          
          onSuccess(for {
              nazguls <- nazgulsF
              rb <- rbF
          } yield (nazguls, rb)) { case (nazguls, rb) =>
              
              val intercepts = nazguls.flatMap { n =>
                  routesMap.map { case (route, routeLength) =>
                      // Simplified intercept calculation mapping
                      val rbTurnsToReach = routeLength - rb.routeIdx
                      val turnsToIntercept = if (n.region == rb.trueRegion) 0 else 2 
                      val interceptWindow = rbTurnsToReach - turnsToIntercept
                      val score = if (interceptWindow >= 0) 1.0 - (turnsToIntercept.toDouble / routeLength.toDouble) else 0.0
                      
                      s"""{"nazgul": "${n.id}", "route": "$route", "interceptWindow": $interceptWindow, "score": $score}"""
                  }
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

            val events = Consumer.plainSource(consumerSettings, Subscriptions.topics("game.broadcast"))
              .map { msg =>
                val record = msg.value()
                var jsonStr = record.toString
                
                if (msg.key() == "WorldStateSnapshot") {
                   jsonStr = s"""{"type":"WorldStateSnapshot", "data": $jsonStr, "turn": ${record.get("turn")}}"""
                   if (side == "SHADOW") {
                       val rbRec = record.get("ringBearer").asInstanceOf[GenericRecord]
                       val isExposed = rbRec.get("exposed").asInstanceOf[Boolean]
                       if (!isExposed) {
                           jsonStr = jsonStr.replaceAll("\"trueRegion\": \"[^\"]+\"", "\"trueRegion\": \"\"")
                       }
                   }
                } else if (msg.key() == "GameOver") {
                   jsonStr = s"""{"type":"GameOver", "winner": "${record.get("winner")}", "cause": "${record.get("cause")}"}"""
                } else if (msg.key() == "RegionControlChanged") {
                    val sideClass = if (record.get("controlledBy").toString == "FREE_PEOPLES") "free-peoples" else "shadow"
                    jsonStr = s"""{"type":"RegionCaptured", "region": "${record.get("regionId")}", "newClass": "$sideClass"}"""
                } else if (msg.key() == "BattleResolved") {
                    jsonStr = s"""{"type":"BattleResolved", "region": "${record.get("regionId")}", "attackerWon": ${record.get("attackerWon")}, "attackerStrength": ${record.get("attackerStrength")}, "defenderStrength": ${record.get("defenderStrength")}}"""
                } else if (msg.key() == "UnitMoved") {
                    val uId = record.get("unitId").toString
                    val toReg = record.get("toRegion").toString
                    if (side == "SHADOW" && uId == "ring-bearer") {
                        jsonStr = s"""{"type":"noop"}"""
                    } else {
                        jsonStr = s"""{"type":"UnitMoved", "unitId": "$uId", "toRegion": "$toReg"}"""
                    }
                } else if (msg.key() == "RingBearerSpotted") {
                    if (side == "FREE_PEOPLES") {
                        jsonStr = s"""{"type":"noop"}"""
                    } else {
                        jsonStr = s"""{"type":"RingBearerSpotted", "pathId": "${record.get("pathId")}"}"""
                    }
                } else if (msg.key() == "RingBearerDetected") {
                    if (side == "FREE_PEOPLES") {
                        jsonStr = s"""{"type":"noop"}"""
                    } else {
                        jsonStr = s"""{"type":"RingBearerDetected", "regionId": "${record.get("regionId")}"}"""
                    }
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
