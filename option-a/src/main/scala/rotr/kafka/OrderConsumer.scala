package rotr.kafka

import akka.actor.typed.ActorSystem
import akka.kafka.{ConsumerSettings, Subscriptions}
import akka.kafka.scaladsl.Consumer
import akka.stream.scaladsl.Sink
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import org.apache.avro.generic.GenericRecord
import akka.cluster.sharding.typed.scaladsl.ClusterSharding
import rotr.actors.{UnitActor, RingBearerActor, PathActor, WorldStateActor}
import scala.concurrent.Future
import akka.stream.scaladsl.Sink
import rotr.models.TurnOrder

object OrderConsumer {

  def start(schemaRegistryUrl: String, bootstrapServers: String, allUnits: Map[String, rotr.models.UnitConfig])(implicit system: ActorSystem[_]): Future[akka.Done] = {
    val deserializer = new KafkaAvroDeserializer()
    deserializer.configure(
      java.util.Collections.singletonMap("schema.registry.url", schemaRegistryUrl),
      false
    )

    val consumerSettings = ConsumerSettings(system, new StringDeserializer, deserializer.asInstanceOf[org.apache.kafka.common.serialization.Deserializer[GenericRecord]])
      .withBootstrapServers(bootstrapServers)
      .withGroupId("akka-game-engine")
      .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")

        val sharding = ClusterSharding(system)

        Consumer
          .committableSource(consumerSettings, Subscriptions.topics("game.orders.validated"))
          .mapAsync(1) { msg =>
            println(s"OrderConsumer received msg from partition ${msg.record.partition()} offset ${msg.record.offset()}")
            val record = msg.record.value()
            val orderType = record.get("orderType").toString
            val unitId = record.get("unitId").toString
            val playerId = record.get("playerId").toString
            
            val payloadObj = record.get("payload")
            val payload = if (payloadObj.isInstanceOf[java.nio.ByteBuffer]) {
                val bb = payloadObj.asInstanceOf[java.nio.ByteBuffer]
                val arr = new Array[Byte](bb.remaining())
                bb.get(arr)
                new String(arr, "UTF-8")
            } else payloadObj.toString

            if (orderType == "END_TURN") {
                OrderConsumerState.endedPlayers += playerId
                system.log.info(s"END_TURN received from $playerId. Players ready: ${OrderConsumerState.endedPlayers.size}/2")
                
                if (OrderConsumerState.endedPlayers.contains("player1") && OrderConsumerState.endedPlayers.contains("player2")) {
                    system.log.info("Both players submitted END_TURN. Triggering turn processing.")
                    val orders = OrderConsumerState.bufferedOrders.toList
                    OrderConsumerState.bufferedOrders.clear()
                    OrderConsumerState.endedPlayers.clear()
                    
                    try {
                        // Group by order type to enforce turn step execution order
                        val blockOrders = orders.filter(o => o.orderType == "BLOCK_PATH" || o.orderType == "SEARCH_PATH")
                        val reinforceOrders = orders.filter(o => o.orderType == "REINFORCE_REGION" || o.orderType == "DEPLOY_NAZGUL")
                        val fortifyOrders = orders.filter(_.orderType == "FORTIFY_REGION")
                        val maiaOrders = orders.filter(_.orderType == "MAIA_ABILITY")
                        val moveOrders = orders.filter(o => o.orderType == "MOVE_UNIT" || o.orderType == "ASSIGN_ROUTE" || o.orderType == "REDIRECT_UNIT")
                        val attackOrders = orders.filter(_.orderType == "ATTACK_REGION")
                        val destroyOrders = orders.filter(_.orderType == "DESTROY_RING")

                        // Step 3: BlockPath & SearchPath
                        blockOrders.foreach(processOrder(_, allUnits, sharding, system))
                        
                        // Step 4: ReinforceRegion & DeployNazgul
                        reinforceOrders.foreach(processOrder(_, allUnits, sharding, system))

                        // Step 5: FortifyRegion
                        fortifyOrders.foreach(processOrder(_, allUnits, sharding, system))

                        // Step 6: MaiaAbility
                        maiaOrders.foreach(processOrder(_, allUnits, sharding, system))

                        // Step 7: Auto-advance (Move Unit / Routes)
                        import akka.util.Timeout
                        import scala.concurrent.duration._
                        import scala.concurrent.Await
                        import scala.concurrent.Future
                        import akka.actor.typed.scaladsl.AskPattern._
                        implicit val timeout: Timeout = 5.seconds
                        implicit val ec: scala.concurrent.ExecutionContext = system.executionContext

                        moveOrders.foreach(processOrder(_, allUnits, sharding, system))
                        
                        def resolveDestination(currentRegion: String, pathId: String): String = {
                            if (pathId.contains("-to-")) {
                                pathId.split("-to-").last
                            } else if (pathId.startsWith(currentRegion + "-")) {
                                pathId.substring(currentRegion.length + 1)
                            } else if (pathId.endsWith("-" + currentRegion)) {
                                pathId.substring(0, pathId.length - currentRegion.length - 1)
                            } else {
                                pathId // fallback
                            }
                        }

                        val unitStatesF = Future.sequence(allUnits.keys.filter(_ != "ring-bearer").map { u =>
                            sharding.entityRefFor(UnitActor.TypeKey, u).ask(ref => UnitActor.GetState(ref))
                        })
                        val unitStates = Await.result(unitStatesF, 5.seconds)
                        unitStates.filter(s => s.route.nonEmpty && s.routeIdx < s.route.length).foreach { state =>
                            val pathId = state.route(state.routeIdx)
                            val pathState = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.GetState(ref))(3.seconds), 3.seconds)
                            
                            val isBlockedForUnit = pathState.status == "BLOCKED" && allUnits(state.id).side == rotr.models.FreePeoples
                            
                            if (!isBlockedForUnit) {
                                val nextRegion = resolveDestination(state.region, pathId)
                                sharding.entityRefFor(UnitActor.TypeKey, state.id) ! UnitActor.AdvanceRoute(pathState.status, nextRegion, system.ignoreRef)
                                
                                val mvSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "UnitMoved", "fields": [
                                  {"name": "unitId", "type": "string"},
                                  {"name": "toRegion", "type": "string"}
                                ]}"""
                                val mvSchema = new org.apache.avro.Schema.Parser().parse(mvSchemaStr)
                                val rEventMv = new org.apache.avro.generic.GenericData.Record(mvSchema)
                                rEventMv.put("unitId", state.id)
                                rEventMv.put("toRegion", nextRegion)
                                EventProducer.publish("game.broadcast", "UnitMoved", rEventMv)
                                
                                val regSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RegionControlChanged", "fields": [
                                  {"name": "regionId", "type": "string"},
                                  {"name": "controlledBy", "type": "string"}
                                ]}"""
                                val regSchema = new org.apache.avro.Schema.Parser().parse(regSchemaStr)
                                val rEventReg = new org.apache.avro.generic.GenericData.Record(regSchema)
                                rEventReg.put("regionId", nextRegion)
                                rEventReg.put("controlledBy", if(allUnits(state.id).side == rotr.models.FreePeoples) "FREE_PEOPLES" else "SHADOW")
                                EventProducer.publish("game.broadcast", "RegionControlChanged", rEventReg)
                            }
                        }

                        // Auto-advance Ring Bearer
                        val rbState = Await.result(sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref)), 3.seconds)
                        if (rbState.route.nonEmpty && rbState.routeIdx < rbState.route.length) {
                            val pathId = rbState.route(rbState.routeIdx)
                            val pathState = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.GetState(ref))(3.seconds), 3.seconds)
                            if (pathState.status != "BLOCKED") {
                                val nextRegion = resolveDestination(rbState.trueRegion, pathId)
                                sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.AdvanceRoute(pathState.status, nextRegion, system.ignoreRef)
                            
                            val rbSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RingBearerMoved", "fields": [
                              {"name": "trueRegion", "type": "string"},
                              {"name": "turn", "type": "int"},
                              {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                            ]}"""
                            val rbSchema = new org.apache.avro.Schema.Parser().parse(rbSchemaStr)
                            val rbEvent = new org.apache.avro.generic.GenericData.Record(rbSchema)
                            rbEvent.put("trueRegion", nextRegion)
                            rbEvent.put("turn", OrderConsumerState.currentTurn)
                            rbEvent.put("timestamp", System.currentTimeMillis())
                            EventProducer.publish("game.ring.position", "ring-bearer", rbEvent)
                            }
                        }

                        // Step 8: Attack Region
                        attackOrders.foreach { order =>
                            val targetRegion = order.payload.replace("\"", "")
                            val attackerStateOpt = unitStates.find(_.id == order.unitId)
                            if (attackerStateOpt.isDefined) {
                                val attackerState = attackerStateOpt.get
                                val regionState = Await.result(sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, targetRegion).ask(ref => rotr.actors.RegionActor.GetState(ref)), 3.seconds)
                                
                                val attackerConf = allUnits(attackerState.id)
                                val defenders = unitStates.filter(u => u.region == targetRegion && allUnits(u.id).side != attackerConf.side && u.status == "ACTIVE")
                                val defenderPowerRaw = if (defenders.nonEmpty) defenders.map(_.strength).sum else 0
                                
                                val attackerLeadership = unitStates.exists(u => u.region == attackerState.region && allUnits(u.id).side == attackerConf.side && allUnits(u.id).leadership)
                                val defenderLeadership = defenders.exists(u => allUnits(u.id).leadership)
                                
                                val attackerLBonus = if (attackerLeadership) 1 else 0
                                val fortBonus = if (regionState.fortified) 2 else 0
                                
                                val (attackerWon, damage) = rotr.models.CombatSystem.resolveCombat(
                                  attackerPowerRaw = attackerState.strength,
                                  defenderPowerRaw = defenderPowerRaw + (if (defenderLeadership) 1 else 0),
                                  terrainBonus = 0, // Simplification
                                  fortificationBonus = fortBonus,
                                  ignoresFortress = attackerConf.ignoresFortress,
                                  leadershipBonus = attackerLBonus
                                )
                                
                                if (attackerWon) {
                                    defenders.foreach { d => sharding.entityRefFor(UnitActor.TypeKey, d.id) ! UnitActor.ApplyDamage(damage, system.ignoreRef) }
                                } else {
                                    sharding.entityRefFor(UnitActor.TypeKey, attackerState.id) ! UnitActor.ApplyDamage(damage, system.ignoreRef)
                                }
                                
                                sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, targetRegion) ! rotr.actors.RegionActor.ResolveBattle(attackerWon, system.ignoreRef)
                                
                                // Emit BattleResolved
                                val battleSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "BattleResolved", "fields": [
                                  {"name": "regionId", "type": "string"},
                                  {"name": "attackerWon", "type": "boolean"},
                                  {"name": "attackerStrength", "type": "int"},
                                  {"name": "defenderStrength", "type": "int"},
                                  {"name": "turn", "type": "int"},
                                  {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                ]}"""
                                val bSchema = new org.apache.avro.Schema.Parser().parse(battleSchemaStr)
                                val bEvent = new org.apache.avro.generic.GenericData.Record(bSchema)
                                bEvent.put("regionId", targetRegion)
                                bEvent.put("attackerWon", attackerWon)
                                bEvent.put("attackerStrength", attackerState.strength + attackerLBonus)
                                bEvent.put("defenderStrength", defenderPowerRaw + fortBonus + (if (defenderLeadership) 1 else 0))
                                bEvent.put("turn", OrderConsumerState.currentTurn)
                                bEvent.put("timestamp", System.currentTimeMillis())
                                EventProducer.publish("game.broadcast", "BattleResolved", bEvent)

                                if (attackerWon) {
                                    val newControl = if (allUnits(order.unitId).side == rotr.models.FreePeoples) "FREE_PEOPLES" else "SHADOW"
                                    sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, targetRegion) ! rotr.actors.RegionActor.UpdateControl(newControl, system.ignoreRef)
                                    
                                    // Move Unit
                                    sharding.entityRefFor(UnitActor.TypeKey, order.unitId) ! UnitActor.MoveUnit(targetRegion, system.ignoreRef)
                                    
                                    // Broadcast UnitMoved
                                    val mvSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "UnitMoved", "fields": [
                                      {"name": "unitId", "type": "string"},
                                      {"name": "toRegion", "type": "string"}
                                    ]}"""
                                    val mvSchema = new org.apache.avro.Schema.Parser().parse(mvSchemaStr)
                                    val rEventMv = new org.apache.avro.generic.GenericData.Record(mvSchema)
                                    rEventMv.put("unitId", order.unitId)
                                    rEventMv.put("toRegion", targetRegion)
                                    EventProducer.publish("game.broadcast", "UnitMoved", rEventMv)
                                    
                                    // Broadcast RegionControlChanged
                                    val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RegionControlChanged", "fields": [
                                      {"name": "regionId", "type": "string"},
                                      {"name": "controlledBy", "type": "string"}
                                    ]}"""
                                    val schema = new org.apache.avro.Schema.Parser().parse(schemaStr)
                                    val rEvent = new org.apache.avro.generic.GenericData.Record(schema)
                                    rEvent.put("regionId", targetRegion)
                                    rEvent.put("controlledBy", newControl)
                                    EventProducer.publish("game.broadcast", "RegionControlChanged", rEvent)
                                    
                                    if (targetRegion == "isengard" && newControl == "FREE_PEOPLES") {
                                        system.log.info("Isengard captured by Free Peoples. Saruman is now disabled.")
                                        OrderConsumerState.isengardDestroyed = true
                                    }
                                } else {
                                    sharding.entityRefFor(UnitActor.TypeKey, order.unitId) ! UnitActor.ApplyDamage(attackerState.strength, system.ignoreRef)
                                }
                            }
                        }

                        // Destroy Ring checks
                        destroyOrders.foreach(processOrder(_, allUnits, sharding, system))

                        // Step 9, 10, 11: Decrement Timers
                        allUnits.keys.foreach { unitId =>
                            sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.DecrementTimers(system.ignoreRef)
                        }
                        val knownRegions = List("shire", "bree", "rivendell", "moria", "lothlorien", "rohan", "isengard", "gondor", "mordor", "mount-doom")
                        knownRegions.foreach { r =>
                            sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, r) ! rotr.actors.RegionActor.DecrementFortify(system.ignoreRef)
                        }
                        val knownPaths = List("shire-bree", "bree-rivendell", "rivendell-moria", "moria-lothlorien", "lothlorien-rohan", "rohan-isengard", "rohan-gondor", "gondor-mordor", "mordor-mount-doom")
                        knownPaths.foreach { p =>
                            sharding.entityRefFor(PathActor.TypeKey, p) ! PathActor.DecrementTempTimer(blockerPresent = false, system.ignoreRef)
                        }

                        // Step 12 & 13: WorldStateActor Turn processing
                        try {
                            val processResult = sharding.entityRefFor(WorldStateActor.TypeKey, "singleton").ask[rotr.actors.WorldStateActor.Confirmation](ref => WorldStateActor.ProcessTurn(OrderConsumerState.currentTurn, ref))(akka.util.Timeout(10.seconds))
                            val res = scala.concurrent.Await.result(processResult, 10.seconds).asInstanceOf[rotr.actors.WorldStateActor.TurnProcessed]
                            
                            OrderConsumerState.currentTurn = res.turn
                            system.log.info(s"Turn processed. Server actual next turn: ${res.turn}")
                        } catch {
                            case e: Exception =>
                                system.log.error("Exception during turn processing! Turn aborted but stream will continue.", e)
                        }
                    } catch {
                        case e: Exception =>
                            system.log.error("Exception during turn processing! Turn aborted but stream will continue.", e)
                    }
                }

            } else {
                OrderConsumerState.currentTurn = record.get("turn").asInstanceOf[Int]
                
                val turnOrder = TurnOrder(playerId, unitId, orderType, payload, OrderConsumerState.currentTurn)
                OrderConsumerState.bufferedOrders += turnOrder
                system.log.info(s"Buffered order: $turnOrder")
            }

            Future.successful(msg.committableOffset)
      }
      .mapAsync(1)(offset => offset.commitScaladsl())
      .runWith(Sink.ignore)
  }

  private def processOrder(order: TurnOrder, allUnits: Map[String, rotr.models.UnitConfig], sharding: akka.cluster.sharding.typed.scaladsl.ClusterSharding, system: ActorSystem[_]): Unit = {
      val unitConfOpt = allUnits.get(order.unitId)
      if (unitConfOpt.isEmpty) return
      
      val unitConf = unitConfOpt.get
      val orderType = order.orderType
      val payload = order.payload
      val unitId = order.unitId

      val isGuard = unitConf.unitClass == "FellowshipGuard"
      val isNazgul = unitConf.unitClass == "Nazgul"
      val isUruk = unitConf.unitClass == "UrukHaiLegion"
      val isSaruman = unitConf.maia && unitConf.side == rotr.models.Shadow
      val isFrodo = unitConf.unitClass == "RingBearer"
      
      if (orderType == "ASSIGN_ROUTE") {
          import spray.json._
          import DefaultJsonProtocol._
          try {
              val route = payload.parseJson.convertTo[List[String]]
              if (isFrodo) {
                  sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.AssignRoute(route, system.ignoreRef)
              } else {
                  sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.AssignRoute(route, system.ignoreRef)
              }
          } catch { case e: Exception => system.log.error("Failed to parse ASSIGN_ROUTE payload", e) }
      } else if (orderType == "REDIRECT_UNIT") {
          import spray.json._
          import DefaultJsonProtocol._
          try {
              val route = payload.parseJson.convertTo[List[String]]
              if (isFrodo) {
                  sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.RedirectRoute(route, system.ignoreRef)
              } else {
                  sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.RedirectRoute(route, system.ignoreRef)
              }
          } catch { case e: Exception => system.log.error("Failed to parse REDIRECT_UNIT payload", e) }
      } else if (orderType == "REINFORCE_REGION") {
          sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.HealUnit(2, system.ignoreRef)
      } else if (orderType == "DEPLOY_NAZGUL" && isNazgul) {
          val region = payload.replace("\"", "")
          sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.MoveUnit(region, system.ignoreRef)
      } else if (orderType == "FORTIFY_REGION") {
          val region = payload.replace("\"", "")
          sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, region) ! rotr.actors.RegionActor.Fortify(system.ignoreRef)
      } else if (orderType == "SEARCH_PATH") {
          val pathId = payload.replace("\"", "")
          sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.SearchPath(system.ignoreRef)
      } else if (orderType == "ATTACK_REGION") {
          val region = payload.replace("\"", "")
          
          if (region == "isengard" && unitConf.side == rotr.models.FreePeoples) {
              system.log.info("Isengard attacked by Free Peoples. Saruman is now disabled.")
              OrderConsumerState.isengardDestroyed = true
          }

      } else if (orderType == "MAIA_ABILITY") {
          val pathId = payload.replace("\"", "")
          if (unitConf.maia) {
              if (unitConf.side == rotr.models.FreePeoples) {
                  sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.MaiaAbilityGandalf(system.ignoreRef)
              } else if (unitConf.side == rotr.models.Shadow) {
                  if (OrderConsumerState.isengardDestroyed) {
                      system.log.info("Saruman Maia Ability failed: Isengard has been destroyed!")
                  } else {
                      sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.MaiaAbilitySaruman(system.ignoreRef)
                  }
              }
          }
      } else if (orderType == "BLOCK_PATH") {
          val pathId = payload.replace("\"", "")
          if (isNazgul && OrderConsumerState.guardLocation != "" && pathId.contains(OrderConsumerState.guardLocation)) {
              system.log.info(s"Nazgul block failed: FellowshipGuard is present at ${OrderConsumerState.guardLocation}")
          } else {
              if (isNazgul) {
                  OrderConsumerState.nazgulBlockedPaths += (unitId -> pathId)
              }
              sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.BlockPath(system.ignoreRef)
          }
      } else if (orderType == "DESTROY_RING") {
          sharding.entityRefFor(WorldStateActor.TypeKey, "singleton") ! WorldStateActor.DestroyRing(system.ignoreRef)
      } else if (orderType == "PROCESS_TURN") {
          val pathId = payload.replace("\"", "")
          sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.DecrementTempTimer(blockerPresent = true, system.ignoreRef)
      }
  }
}

object OrderConsumerState {
  var bufferedOrders: scala.collection.mutable.ListBuffer[rotr.models.TurnOrder] = scala.collection.mutable.ListBuffer()
  var currentTurn: Int = 0
  var guardLocation: String = ""
  var isengardDestroyed: Boolean = false
  var nazgulBlockedPaths: scala.collection.mutable.Map[String, String] = scala.collection.mutable.Map()
  var endedPlayers: scala.collection.mutable.Set[String] = scala.collection.mutable.Set()
}
