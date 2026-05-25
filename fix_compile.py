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

# 1. Fix UnitActor, RegionActor, PathActor maxRestarts
for actor in ['UnitActor', 'RegionActor', 'PathActor']:
    patch_file(f'option-a/src/main/scala/rotr/actors/{actor}.scala', [
        ('.withMaxRestarts(5, 60.seconds)', '.withMaxRestarts(5)')
    ])

# 2. Fix ApiRouter implicit scheduler and ask
patch_file('option-a/src/main/scala/rotr/http/ApiRouter.scala', [
    ('implicit val timeout: Timeout = 3.seconds\n          import system.executionContext',
     'implicit val timeout: Timeout = 3.seconds\n          import system.executionContext\n          import akka.actor.typed.scaladsl.AskPattern._\n          implicit val scheduler = system.scheduler')
])

# 3. Fix Topology1 branch array
patch_file('option-a/src/main/scala/rotr/kafka/Topology1.scala', [
    ('val (validated, dlq) = validationResults.branch(\n      (k, _) => k == "validated",\n      (k, _) => k == "dlq"\n    )',
     'val branches = validationResults.branch(\n      (k, _) => k == "validated",\n      (k, _) => k == "dlq"\n    )\n    val validated = branches(0)\n    val dlq = branches(1)')
])
