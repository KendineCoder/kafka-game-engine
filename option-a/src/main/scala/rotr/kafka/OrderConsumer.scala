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

  def normalizePathId(pid: String): String = {
    rotr.models.GameMap.paths.find(pt => s"${pt._1}-to-${pt._2}" == pid || s"${pt._2}-to-${pt._1}" == pid)
      .map(pt => s"${pt._1}-to-${pt._2}")
      .getOrElse(pid)
  }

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
                        OrderConsumerState.newlyOpenedPathsThisTurn.clear()
                        // Group by order type to enforce turn step execution order
                        val blockOrders = orders.filter(o => o.orderType == "BLOCK_PATH" || o.orderType == "SEARCH_PATH")
                        val reinforceOrders = orders.filter(o => o.orderType == "REINFORCE_REGION" || o.orderType == "DEPLOY_NAZGUL")
                        val fortifyOrders = orders.filter(_.orderType == "FORTIFY_REGION")
                        val maiaOrders = orders.filter(_.orderType == "MAIA_ABILITY")
                        val moveOrders = orders.filter(o => o.orderType == "MOVE_UNIT" || o.orderType == "ASSIGN_ROUTE" || o.orderType == "REDIRECT_UNIT")
                        val attackOrders = orders.filter(_.orderType == "ATTACK_REGION")
                        val destroyOrders = orders.filter(_.orderType == "DESTROY_RING")

                        import akka.util.Timeout
                        import scala.concurrent.duration._
                        import scala.concurrent.Await
                        import scala.concurrent.Future
                        import akka.actor.typed.scaladsl.AskPattern._
                        implicit val timeout: Timeout = 5.seconds
                        implicit val ec: scala.concurrent.ExecutionContext = system.executionContext
                        
                        val unitStatesF = Future.sequence(allUnits.keys.filter(id => allUnits(id).unitClass != "RingBearer").toList.map { u =>
                            sharding.entityRefFor(UnitActor.TypeKey, u).ask(ref => UnitActor.GetState(ref))
                        })
                        val unitStates = Await.result(unitStatesF, 5.seconds)

                        // Step 3 presence check: A path remains BLOCKED only while the blocking unit stays at one of its endpoint regions.
                        // If the blocking Nazgul moves away, is destroyed, or is respawning, the path reverts to OPEN.
                        OrderConsumerState.nazgulBlockedPaths.toList.foreach { case (nid, pId) =>
                            val nazgulStateOpt = unitStates.find(_.id == nid)
                            val pathEndpoints = pId.split("-to-").toSet
                            val shouldClear = nazgulStateOpt.forall { ns =>
                                ns.status != "ACTIVE" || !pathEndpoints.contains(ns.region)
                            }
                            if (shouldClear) {
                                sharding.entityRefFor(PathActor.TypeKey, pId) ! PathActor.ClearPath(system.ignoreRef)
                                OrderConsumerState.nazgulBlockedPaths -= nid
                                system.log.info(s"Nazgul $nid is no longer active or at path $pId endpoints. Path is unblocked.")
                                // Broadcast path unblocked
                                val psSchema = new org.apache.avro.Schema.Parser().parse("""{"namespace": "rotr.events", "type": "record", "name": "PathStatusChanged", "fields": [{"name": "pathId", "type": "string"}, {"name": "status", "type": "string"}]}""")
                                val psRecord = new org.apache.avro.generic.GenericData.Record(psSchema)
                                psRecord.put("pathId", pId)
                                psRecord.put("status", "OPEN")
                                EventProducer.publish("game.broadcast", "PathStatusChanged", psRecord)
                            }
                        }

                        // Step 3: BlockPath & SearchPath
                        blockOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))
                        
                        // Check newly blocked paths for RouteCompromised
                        val newlyBlocked = blockOrders.filter(_.orderType == "BLOCK_PATH").map(o => normalizePathId(o.payload.replace("\"", "")))
                        val compromisedUnits = scala.collection.mutable.Set[String]()
                        newlyBlocked.foreach { path =>
                            unitStates.foreach { u =>
                                if (u.route.drop(u.routeIdx).contains(path)) {
                                    compromisedUnits += u.id
                                    val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RouteCompromised", "fields": [
                                      {"name": "unitId", "type": "string"},
                                      {"name": "pathId", "type": "string"},
                                      {"name": "turn", "type": "int"},
                                      {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                    ]}"""
                                    val record = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
                                    record.put("unitId", u.id)
                                    record.put("pathId", path)
                                    record.put("turn", OrderConsumerState.currentTurn)
                                    record.put("timestamp", System.currentTimeMillis())
                                    EventProducer.publish("game.broadcast", "RouteCompromised", record)
                                }
                            }
                        }
                        
                        // Step 4: ReinforceRegion & DeployNazgul
                        reinforceOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))

                        // Step 5: FortifyRegion
                        fortifyOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))

                        // Step 6: MaiaAbility
                        maiaOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))

                        // Step 7: Auto-advance (Move Unit / Routes)
                        moveOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))
                        
                        def resolveDestination(currentRegion: String, pathId: String): String = {
                            val endpoints = pathId.split("-to-")
                            if (endpoints.length == 2) {
                                if (endpoints(0) == currentRegion) endpoints(1)
                                else if (endpoints(1) == currentRegion) endpoints(0)
                                else currentRegion
                            } else {
                                pathId // fallback
                            }
                        }

                        val latestUnitStatesF = Future.sequence(allUnits.keys.filter(id => allUnits(id).unitClass != "RingBearer").toList.map { u =>
                            sharding.entityRefFor(UnitActor.TypeKey, u).ask[UnitActor.UnitStateResponse](ref => UnitActor.GetState(ref))
                        })
                        val latestUnitStates = Await.result(latestUnitStatesF, 5.seconds)

                        latestUnitStates.foreach { state =>
                            if (state.route.nonEmpty && state.routeIdx < state.route.length && !compromisedUnits.contains(state.id)) {
                                val pathId = state.route(state.routeIdx)
                                val pathState = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.GetState(ref))(3.seconds), 3.seconds)
                                
                                val isShadowUnit = allUnits(state.id).side == rotr.models.Shadow
                                if (pathState.status != "BLOCKED" || isShadowUnit) {
                                    val nextRegion = resolveDestination(state.region, pathId)
                                    val effectiveStatus = if (isShadowUnit && pathState.status == "BLOCKED") "OPEN" else pathState.status
                                    sharding.entityRefFor(UnitActor.TypeKey, state.id) ! UnitActor.AdvanceRoute(effectiveStatus, nextRegion, system.ignoreRef)
                                    
                                    val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "UnitMoved", "fields": [
                                      {"name": "unitId", "type": "string"},
                                      {"name": "toRegion", "type": "string"}
                                    ]}"""
                                    val schema = new org.apache.avro.Schema.Parser().parse(schemaStr)
                                    val rEvent = new org.apache.avro.generic.GenericData.Record(schema)
                                    rEvent.put("unitId", state.id)
                                    rEvent.put("toRegion", nextRegion)
                                    EventProducer.publish("game.broadcast", "UnitMoved", rEvent)
                                    
                                    if (allUnits(state.id).unitClass == "FellowshipGuard") {
                                        OrderConsumerState.guardLocations += (state.id -> nextRegion)
                                    }
                                    if (allUnits(state.id).unitClass == "Nazgul") {
                                        OrderConsumerState.nazgulBlockedPaths.find(_._1 == state.id).foreach { case (nid, pId) =>
                                            val pEndpoints = pId.split("-to-").toSet
                                            if (!pEndpoints.contains(nextRegion)) {
                                                sharding.entityRefFor(PathActor.TypeKey, pId) ! PathActor.ClearPath(system.ignoreRef)
                                                OrderConsumerState.nazgulBlockedPaths -= nid
                                                system.log.info(s"Nazgul $nid left path $pId endpoints, path is unblocked.")
                                                val clrSchema = new org.apache.avro.Schema.Parser().parse("""{"namespace": "rotr.events", "type": "record", "name": "PathStatusChanged", "fields": [{"name": "pathId", "type": "string"}, {"name": "status", "type": "string"}]}""")
                                                val clrRecord = new org.apache.avro.generic.GenericData.Record(clrSchema)
                                                clrRecord.put("pathId", pId)
                                                clrRecord.put("status", "OPEN")
                                                EventProducer.publish("game.broadcast", "PathStatusChanged", clrRecord)
                                            }
                                        }
                                    }
                                    
                                    if (state.routeIdx + 1 == state.route.length) {
                                        val cSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RouteComplete", "fields": [
                                          {"name": "unitId", "type": "string"},
                                          {"name": "turn", "type": "int"},
                                          {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                        ]}"""
                                        val cRecord = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(cSchemaStr))
                                        cRecord.put("unitId", state.id)
                                        cRecord.put("turn", OrderConsumerState.currentTurn)
                                        cRecord.put("timestamp", System.currentTimeMillis())
                                        EventProducer.publish("game.broadcast", "RouteComplete", cRecord)
                                    }
                                    
                                    if (allUnits(state.id).unitClass == "GondorArmy" || allUnits(state.id).unitClass == "UrukHaiLegion") {
                                        val rEventReg = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse("""{"namespace": "rotr.events", "type": "record", "name": "RegionControlChanged", "fields": [{"name": "regionId", "type": "string"}, {"name": "controlledBy", "type": "string"}]}"""))
                                        rEventReg.put("regionId", nextRegion)
                                        rEventReg.put("controlledBy", if(allUnits(state.id).side == rotr.models.FreePeoples) "FREE_PEOPLES" else "SHADOW")
                                        EventProducer.publish("game.broadcast", "RegionControlChanged", rEventReg)
                                    }
                                }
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
                              
                              if (pathState.surveillanceLevel >= 1 && OrderConsumerState.currentTurn > 3) {
                                  sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.SetExposed(true, OrderConsumerState.currentTurn, Some(nextRegion), system.ignoreRef)
                                  val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RingBearerSpotted", "fields": [
                                    {"name": "regionId", "type": "string"},
                                    {"name": "turn", "type": "int"},
                                    {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                  ]}"""
                                  val record = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
                                  record.put("regionId", nextRegion)
                                  record.put("turn", OrderConsumerState.currentTurn)
                                  record.put("timestamp", System.currentTimeMillis())
                                  EventProducer.publish("game.ring.detection", "RingBearerSpotted", record)
                              }
                              if (pathState.surveillanceLevel == 3 && OrderConsumerState.currentTurn <= 3) {
                                  // Saruman overrides the turn <= 3 rule
                                  sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.SetExposed(true, OrderConsumerState.currentTurn, Some(nextRegion), system.ignoreRef)
                                  val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RingBearerSpotted", "fields": [
                                    {"name": "regionId", "type": "string"},
                                    {"name": "turn", "type": "int"},
                                    {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                  ]}"""
                                  val record = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
                                  record.put("regionId", nextRegion)
                                  record.put("turn", OrderConsumerState.currentTurn)
                                  record.put("timestamp", System.currentTimeMillis())
                                  EventProducer.publish("game.ring.detection", "RingBearerSpotted", record)
                              }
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

                                val otherAttackingAllies = unitStates.filter(u => u.region == attackerState.region && u.id != attackerState.id && allUnits(u.id).side == attackerConf.side && u.status == "ACTIVE")
                                val otherDefendingAllies = defenders.filter(u => !allUnits(u.id).leadership)

                                val attackerLBonus = if (attackerLeadership && otherAttackingAllies.nonEmpty) 1 else 0
                                val defenderLBonus = if (defenderLeadership && otherDefendingAllies.nonEmpty) 1 else 0

                                val fortBonus = if (regionState.fortified) 2 else 0
                                val terrainBonus = if (attackerConf.unitClass == "Nazgul") 0 else regionState.terrainBonus
                                
                                val (attackerWon, damage) = rotr.models.CombatSystem.resolveCombat(
                                    attackerPowerRaw = attackerState.strength,
                                    defenderPowerRaw = defenderPowerRaw + defenderLBonus,
                                    terrainBonus = terrainBonus,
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
                        destroyOrders.foreach(processOrder(_, allUnits, sharding, system, unitStates))

                        // Step 9: Detection
                        if (OrderConsumerState.currentTurn > 3) {
                            val rbStateCurrent = Await.result(sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask(ref => RingBearerActor.GetState(ref))(3.seconds), 3.seconds)
                            
                            val activeNazguls = unitStates.filter(u => allUnits(u.id).unitClass == "Nazgul" && u.status == "ACTIVE")
                            val sauron = unitStates.find(u => allUnits(u.id).unitClass == "Maia" && allUnits(u.id).side == rotr.models.Shadow && allUnits(u.id).indestructible && u.status == "ACTIVE" && u.region == "mordor")
                            val sauronBonus = if (sauron.isDefined) 1 else 0
                            
                            var exposed = false
                            activeNazguls.foreach { n =>
                                val baseRange = allUnits(n.id).detectionRange
                                val effectiveRange = baseRange + sauronBonus
                                if (rotr.models.GameMap.distance(n.region, rbStateCurrent.trueRegion) <= effectiveRange) {
                                    exposed = true
                                    system.log.info(s"Ring Bearer detected by Nazgul ${n.id} from ${n.region} (Range: $effectiveRange, Target: ${rbStateCurrent.trueRegion})")
                                }
                            }
                            
                            if (exposed && !rbStateCurrent.exposed) {
                                sharding.entityRefFor(RingBearerActor.TypeKey, "singleton") ! RingBearerActor.SetExposed(true, OrderConsumerState.currentTurn, Some(rbStateCurrent.trueRegion), system.ignoreRef)
                                
                                val schemaStr = """{"namespace": "rotr.events", "type": "record", "name": "RingBearerDetected", "fields": [
                                  {"name": "regionId", "type": "string"},
                                  {"name": "turn", "type": "int"},
                                  {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
                                ]}"""
                                val record = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(schemaStr))
                                record.put("regionId", rbStateCurrent.trueRegion)
                                record.put("turn", OrderConsumerState.currentTurn)
                                record.put("timestamp", System.currentTimeMillis())
                                EventProducer.publish("game.ring.detection", "RingBearerDetected", record)
                            }
                        }

                        // Step 10: Decrement Timers
                        allUnits.keys.foreach { unitId =>
                            sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.DecrementTimers(system.ignoreRef)
                        }
                        val knownRegions = rotr.models.GameMap.paths.flatMap(p => List(p._1, p._2)).distinct
                        knownRegions.foreach { r =>
                            sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, r) ! rotr.actors.RegionActor.DecrementFortify(system.ignoreRef)
                        }
                        val knownPaths = rotr.models.GameMap.paths.map(p => s"${p._1}-to-${p._2}")
                        val decrementFutures = knownPaths.map { p =>
                            if (OrderConsumerState.newlyOpenedPathsThisTurn.contains(p)) {
                                Future.successful(())
                            } else {
                                val blockerPresent = OrderConsumerState.nazgulBlockedPaths.exists(_._2 == p)
                                sharding.entityRefFor(PathActor.TypeKey, p)
                                  .ask[PathActor.Confirmation](ref => PathActor.DecrementTempTimer(blockerPresent, ref))(5.seconds)
                                  .map {
                                      case PathActor.Accepted(msg) if msg.startsWith("Reverted to") =>
                                          val nextStatus = msg.replace("Reverted to ", "")
                                          val psSchema = new org.apache.avro.Schema.Parser().parse("""{"namespace": "rotr.events", "type": "record", "name": "PathStatusChanged", "fields": [{"name": "pathId", "type": "string"}, {"name": "status", "type": "string"}]}""")
                                          val psRecord = new org.apache.avro.generic.GenericData.Record(psSchema)
                                          psRecord.put("pathId", p)
                                          psRecord.put("status", nextStatus)
                                          EventProducer.publish("game.broadcast", "PathStatusChanged", psRecord)
                                      case _ =>
                                          ()
                                  }
                            }
                        }
                        Await.result(Future.sequence(decrementFutures), 10.seconds)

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

  private def processOrder(order: TurnOrder, allUnits: Map[String, rotr.models.UnitConfig], sharding: akka.cluster.sharding.typed.scaladsl.ClusterSharding, system: ActorSystem[_], unitStates: List[UnitActor.UnitStateResponse]): Unit = {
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
          import akka.actor.typed.scaladsl.AskPattern._
          import akka.util.Timeout
          import scala.concurrent.duration._
          implicit val timeout: Timeout = 3.seconds
          implicit val scheduler = system.scheduler
          try {
              val route = payload.parseJson.convertTo[List[String]]
              if (isFrodo) {
                  val f = sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask[RingBearerActor.Confirmation](ref => RingBearerActor.AssignRoute(route, ref))
                  scala.concurrent.Await.result(f, 3.seconds)
              } else {
                  val f = sharding.entityRefFor(UnitActor.TypeKey, unitId).ask[UnitActor.Confirmation](ref => UnitActor.AssignRoute(route, ref))
                  scala.concurrent.Await.result(f, 3.seconds)
              }
          } catch { case e: Exception => system.log.error("Failed to parse ASSIGN_ROUTE payload", e) }
      } else if (orderType == "REDIRECT_UNIT") {
          import spray.json._
          import DefaultJsonProtocol._
          import akka.actor.typed.scaladsl.AskPattern._
          import akka.util.Timeout
          import scala.concurrent.duration._
          implicit val timeout: Timeout = 3.seconds
          implicit val scheduler = system.scheduler
          try {
              val route = payload.parseJson.convertTo[List[String]]
              if (isFrodo) {
                  val f = sharding.entityRefFor(RingBearerActor.TypeKey, "singleton").ask[RingBearerActor.Confirmation](ref => RingBearerActor.RedirectRoute(route, ref))
                  scala.concurrent.Await.result(f, 3.seconds)
              } else {
                  val f = sharding.entityRefFor(UnitActor.TypeKey, unitId).ask[UnitActor.Confirmation](ref => UnitActor.RedirectRoute(route, ref))
                  scala.concurrent.Await.result(f, 3.seconds)
              }
          } catch { case e: Exception => system.log.error("Failed to parse REDIRECT_UNIT payload", e) }
      } else if (orderType == "REINFORCE_REGION") {
          sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.HealUnit(2, system.ignoreRef)
      } else if (orderType == "DEPLOY_NAZGUL" && isNazgul) {
          val region = payload.replace("\"", "")
          sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.MoveUnit(region, system.ignoreRef)
          // Broadcast so the UI icon updates immediately
          val mvSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "UnitMoved", "fields": [{"name": "unitId", "type": "string"}, {"name": "toRegion", "type": "string"}]}"""
          val mvSchema = new org.apache.avro.Schema.Parser().parse(mvSchemaStr)
          val mvRecord = new org.apache.avro.generic.GenericData.Record(mvSchema)
          mvRecord.put("unitId", unitId)
          mvRecord.put("toRegion", region)
          implicit val sys: akka.actor.typed.ActorSystem[_] = system
          EventProducer.publish("game.broadcast", "UnitMoved", mvRecord)
      } else if (orderType == "FORTIFY_REGION") {
          val region = payload.replace("\"", "")
          sharding.entityRefFor(rotr.actors.RegionActor.TypeKey, region) ! rotr.actors.RegionActor.Fortify(system.ignoreRef)
      } else if (orderType == "SEARCH_PATH") {
          val pathId = normalizePathId(payload.replace("\"", ""))
          sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.SearchPath(system.ignoreRef)
      } else if (orderType == "ATTACK_REGION") {
          val region = payload.replace("\"", "")
          
          if (region == "isengard" && unitConf.side == rotr.models.FreePeoples) {
              system.log.info("Isengard attacked by Free Peoples. Saruman is now disabled.")
              OrderConsumerState.isengardDestroyed = true
          }

      } else if (orderType == "MAIA_ABILITY") {
            val pathId = normalizePathId(payload.replace("\"", ""))
            if (unitConf.maia) {
                import akka.util.Timeout
                import scala.concurrent.duration._
                import akka.actor.typed.scaladsl.AskPattern._
                implicit val timeout: Timeout = 3.seconds
                import scala.concurrent.Await
                
                val unitState = Await.result(sharding.entityRefFor(UnitActor.TypeKey, unitId).ask(ref => UnitActor.GetState(ref)), 3.seconds)
                val pathEndpoints = pathId.split("-to-", 2)
                val unitAtEndpoint = pathEndpoints.length == 2 && (pathEndpoints(0) == unitState.region || pathEndpoints(1) == unitState.region)
                
                if (unitState.cooldown > 0) {
                    system.log.info(s"Maia Ability failed: $unitId is on cooldown.")
                } else if (!unitAtEndpoint) {
                    system.log.info(s"Maia Ability failed: $unitId must be at an endpoint of the path.")
                } else {
                    implicit val sys: akka.actor.typed.ActorSystem[_] = system
                    val psSchemaStr = """{"namespace": "rotr.events", "type": "record", "name": "PathStatusChanged", "fields": [{"name": "pathId", "type": "string"}, {"name": "status", "type": "string"}]}"""
                    unitConf.side match {
                        case rotr.models.FreePeoples =>
                            val reply = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.MaiaAbility(rotr.models.FreePeoples, ref)), 3.seconds)
                            reply match {
                                case PathActor.Accepted(_) =>
                                    OrderConsumerState.newlyOpenedPathsThisTurn += pathId
                                    sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.SetCooldown(3, system.ignoreRef)
                                    val psRecord = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(psSchemaStr))
                                    psRecord.put("pathId", pathId)
                                    psRecord.put("status", "TEMPORARILY_OPEN")
                                    EventProducer.publish("game.broadcast", "PathStatusChanged", psRecord)
                                case _ =>
                            }
                        case rotr.models.Shadow =>
                            if (OrderConsumerState.isengardDestroyed) {
                                system.log.info("Saruman Maia Ability failed: Isengard has been destroyed!")
                            } else if (!unitConf.maiaAbilityPaths.contains(pathId)) {
                                system.log.info(s"Saruman Maia Ability failed: $pathId not in maiaAbilityPaths.")
                            } else {
                                val reply = Await.result(sharding.entityRefFor(PathActor.TypeKey, pathId).ask(ref => PathActor.MaiaAbility(rotr.models.Shadow, ref)), 3.seconds)
                                reply match {
                                    case PathActor.Accepted(_) =>
                                        sharding.entityRefFor(UnitActor.TypeKey, unitId) ! UnitActor.SetCooldown(2, system.ignoreRef)
                                        val psRecord = new org.apache.avro.generic.GenericData.Record(new org.apache.avro.Schema.Parser().parse(psSchemaStr))
                                        psRecord.put("pathId", pathId)
                                        psRecord.put("status", "CORRUPTED")
                                        EventProducer.publish("game.broadcast", "PathStatusChanged", psRecord)
                                    case _ =>
                                }
                            }
                        case _ =>
                    }
                }
            }
      } else if (orderType == "BLOCK_PATH") {
            val pathId = normalizePathId(payload.replace("\"", ""))
            val pathEndpoints = pathId.split("-to-").toSet
            
            // Check if any active FellowshipGuard is present at either endpoint of the path using real-time unitStates
            val guardPresent = unitStates.exists { u =>
                allUnits(u.id).unitClass == "FellowshipGuard" && u.status == "ACTIVE" && pathEndpoints.contains(u.region)
            }
            
            if (isNazgul && guardPresent) {
                system.log.warn(s"--- BLOK ENGELLENDİ --- Nazgul block failed: FellowshipGuard (Legolas/Gimli/Aragorn) is present at one of the endpoints of path: $pathId")
            } else {
                if (isNazgul) {
                    OrderConsumerState.nazgulBlockedPaths += (unitId -> pathId)
                }
                sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.BlockPath(system.ignoreRef)
                // Broadcast PathStatusChanged so SSE clients update the map immediately
                val psSchema = new org.apache.avro.Schema.Parser().parse("""{"namespace": "rotr.events", "type": "record", "name": "PathStatusChanged", "fields": [{"name": "pathId", "type": "string"}, {"name": "status", "type": "string"}]}""")
                val psRecord = new org.apache.avro.generic.GenericData.Record(psSchema)
                psRecord.put("pathId", pathId)
                psRecord.put("status", "BLOCKED")
                implicit val sys: akka.actor.typed.ActorSystem[_] = system
                EventProducer.publish("game.broadcast", "PathStatusChanged", psRecord)
            }

      } else if (orderType == "DESTROY_RING") {
          sharding.entityRefFor(WorldStateActor.TypeKey, "singleton") ! WorldStateActor.DestroyRing(system.ignoreRef)
      } else if (orderType == "PROCESS_TURN") {
          val pathId = normalizePathId(payload.replace("\"", ""))
          sharding.entityRefFor(PathActor.TypeKey, pathId) ! PathActor.DecrementTempTimer(blockerPresent = true, system.ignoreRef)
      }
  }
}

object OrderConsumerState {
  var bufferedOrders: scala.collection.mutable.ListBuffer[rotr.models.TurnOrder] = scala.collection.mutable.ListBuffer()
  var currentTurn: Int = 0
  var guardLocations: scala.collection.mutable.Map[String, String] = scala.collection.mutable.Map()
  var isengardDestroyed: Boolean = false
  var nazgulBlockedPaths: scala.collection.mutable.Map[String, String] = scala.collection.mutable.Map()
  var endedPlayers: scala.collection.mutable.Set[String] = scala.collection.mutable.Set()
  val newlyOpenedPathsThisTurn: scala.collection.mutable.Set[String] = scala.collection.mutable.Set()
}
