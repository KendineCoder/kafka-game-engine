import os

filepath = 'option-a/src/main/scala/rotr/http/ApiRouter.scala'
with open(filepath, 'r') as f:
    content = f.read()

# Replace routes logic
old_routes_logic = """          get {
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
                complete(s\"\"\"{ "routes": [ ${scores.mkString(",")} ] }\"\"\")
            }
          }"""

new_routes_logic = """          get {
            implicit val timeout: Timeout = 3.seconds
            import system.executionContext
            val analysisProxy = akka.cluster.typed.ClusterSingleton(system).init(
                akka.cluster.typed.SingletonActor(rotr.actors.AnalysisActor(), "AnalysisActor")
            )
            val f = analysisProxy.ask(ref => rotr.actors.AnalysisActor.GetRouteRisk(ref))
            onSuccess(f) { res =>
                val scores = res.routes.map { r =>
                    s\"\"\"{"name": "${r.name}", "riskScore": ${r.riskScore}}\"\"\"
                }
                complete(s\"\"\"{ "routes": [ ${scores.mkString(",")} ] }\"\"\")
            }
          }"""

# Replace intercept logic
old_intercept_logic = """          get {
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
                        
                        s\"\"\"{"nazgul": "${n.id}", "route": "$route", "interceptWindow": $interceptWindow, "score": $score}\"\"\"
                    }
                }
                
                complete(s\"\"\"{ "intercepts": [ ${intercepts.mkString(",")} ] }\"\"\")
            }
          }"""

new_intercept_logic = """          get {
            implicit val timeout: Timeout = 3.seconds
            import system.executionContext
            val analysisProxy = akka.cluster.typed.ClusterSingleton(system).init(
                akka.cluster.typed.SingletonActor(rotr.actors.AnalysisActor(), "AnalysisActor")
            )
            val f = analysisProxy.ask(ref => rotr.actors.AnalysisActor.GetInterception(ref))
            onSuccess(f) { res =>
                val intercepts = res.plans.map { p =>
                    s\"\"\"{"nazgul": "${p.nazgulId}", "route": "${p.routeName}", "score": ${p.interceptScore}}\"\"\"
                }
                complete(s\"\"\"{ "intercepts": [ ${intercepts.mkString(",")} ] }\"\"\")
            }
          }"""

if old_routes_logic in content:
    content = content.replace(old_routes_logic, new_routes_logic)
else:
    print("Failed to replace routes logic")
    
if old_intercept_logic in content:
    content = content.replace(old_intercept_logic, new_intercept_logic)
else:
    print("Failed to replace intercept logic")

with open(filepath, 'w') as f:
    f.write(content)
