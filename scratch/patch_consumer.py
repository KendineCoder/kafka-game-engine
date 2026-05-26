import os

path = "option-a/src/main/scala/rotr/kafka/OrderConsumer.scala"
if not os.path.exists(path):
    print("Error: path does not exist")
    exit(1)

with open(path, "r", encoding="utf-8") as f:
    content = f.read()

# Target 1: ASSIGN_ROUTE and REDIRECT_UNIT in processOrder
old_route_block = """      if (orderType == "ASSIGN_ROUTE") {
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
          } catch { case e: Exception => system.log.error("Failed to parse REDIRECT_UNIT payload", e) }"""

new_route_block = """      if (orderType == "ASSIGN_ROUTE") {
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
                  Await.result(f, 3.seconds)
              } else {
                  val f = sharding.entityRefFor(UnitActor.TypeKey, unitId).ask[UnitActor.Confirmation](ref => UnitActor.AssignRoute(route, ref))
                  Await.result(f, 3.seconds)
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
                  Await.result(f, 3.seconds)
              } else {
                  val f = sharding.entityRefFor(UnitActor.TypeKey, unitId).ask[UnitActor.Confirmation](ref => UnitActor.RedirectRoute(route, ref))
                  Await.result(f, 3.seconds)
              }
          } catch { case e: Exception => system.log.error("Failed to parse REDIRECT_UNIT payload", e) }"""

# Target 2: unitStates.foreach in auto-advance block
old_foreach_block = """                        unitStates.foreach { state =>
                            if (state.route.nonEmpty && state.routeIdx < state.route.length && !compromisedUnits.contains(state.id)) {"""

new_foreach_block = """                        val latestUnitStatesF = Future.sequence(allUnits.keys.filter(id => allUnits(id).unitClass != "RingBearer").map { u =>
                            sharding.entityRefFor(UnitActor.TypeKey, u).ask[UnitActor.UnitStateResponse](ref => UnitActor.GetState(ref))
                        })
                        val latestUnitStates = Await.result(latestUnitStatesF, 5.seconds)

                        latestUnitStates.foreach { state =>
                            if (state.route.nonEmpty && state.routeIdx < state.route.length && !compromisedUnits.contains(state.id)) {"""

if old_route_block not in content:
    print("Error: old_route_block not found in content!")
    exit(1)

if old_foreach_block not in content:
    print("Error: old_foreach_block not found in content!")
    exit(1)

content = content.replace(old_route_block, new_route_block)
content = content.replace(old_foreach_block, new_foreach_block)

with open(path, "w", encoding="utf-8") as f:
    f.write(content)

print("SUCCESS: OrderConsumer.scala successfully patched!")
