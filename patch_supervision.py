import os

def patch_file(filepath, replacements):
    with open(filepath, 'r') as f:
        content = f.read()
    
    for old, new in replacements:
        if old in content:
            content = content.replace(old, new)
        else:
            print(f"Could not find '{old}' in {filepath}")
            
    with open(filepath, 'w') as f:
        f.write(content)

# Patch UnitActor
patch_file('option-a/src/main/scala/rotr/actors/UnitActor.scala', [
    ('import rotr.models.UnitConfig', 'import rotr.models.UnitConfig\nimport akka.actor.typed.SupervisorStrategy\nimport scala.concurrent.duration._')
])

# Patch RegionActor
patch_file('option-a/src/main/scala/rotr/actors/RegionActor.scala', [
    ('import rotr.models.UnitConfig', 'import rotr.models.UnitConfig\nimport akka.actor.typed.SupervisorStrategy\nimport scala.concurrent.duration._'),
    ('object RegionActor {', 'object RegionActor {\n  case class IllegalOrderException(msg: String) extends RuntimeException(msg)\n'),
    ('def apply(regionId: String, initialControl: String, initialFort: Int): Behavior[Command] = {', 
     'def apply(regionId: String, initialControl: String, initialFort: Int): Behavior[Command] = {\n    Behaviors.supervise(\n      Behaviors.supervise('),
    ('eventHandler = (state, event) => handleEvent(state, event)\n      )\n    }',
     'eventHandler = (state, event) => handleEvent(state, event)\n      )\n    ).onFailure[IllegalOrderException](SupervisorStrategy.resume)\n    ).onFailure[Exception](\n      SupervisorStrategy.restartWithBackoff(minBackoff = 200.millis, maxBackoff = 30.seconds, randomFactor = 0.2)\n        .withMaxRestarts(5, 60.seconds)\n    )\n  }')
])

# Patch PathActor
patch_file('option-a/src/main/scala/rotr/actors/PathActor.scala', [
    ('import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}', 'import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, ReplyEffect}\nimport akka.actor.typed.SupervisorStrategy\nimport scala.concurrent.duration._'),
    ('object PathActor {', 'object PathActor {\n  case class IllegalTransitionException(msg: String) extends RuntimeException(msg)\n'),
    ('def apply(pathId: String): Behavior[Command] = {',
     'def apply(pathId: String): Behavior[Command] = {\n    Behaviors.supervise(\n      Behaviors.supervise('),
    ('eventHandler = (state, event) => handleEvent(state, event)\n    )\n  }',
     'eventHandler = (state, event) => handleEvent(state, event)\n    )\n    ).onFailure[IllegalTransitionException](SupervisorStrategy.resume)\n    ).onFailure[Exception](\n      SupervisorStrategy.restartWithBackoff(minBackoff = 200.millis, maxBackoff = 30.seconds, randomFactor = 0.2)\n        .withMaxRestarts(5, 60.seconds)\n    )\n  }')
])

# Patch Main.scala
patch_file('option-a/src/main/scala/rotr/Main.scala', [
    ('import rotr.kafka.{EventProducer, OrderConsumer, Topology1, Topology2}', 'import rotr.kafka.{EventProducer, OrderConsumer, Topology1, Topology2}\nimport akka.actor.typed.SupervisorStrategy\nimport scala.concurrent.duration._\nimport akka.actor.typed.scaladsl.Behaviors.Supervise'),
    ('Behaviors.setup[Nothing] { context =>',
     'Behaviors.supervise(Behaviors.setup[Nothing] { context =>')
])
