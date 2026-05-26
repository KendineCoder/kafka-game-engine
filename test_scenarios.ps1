$ErrorActionPreference = "Stop"

function Invoke-Rest ($Method, $Uri, $Body) {
    if ($Body) {
        Invoke-RestMethod -Method $Method -Uri $Uri -ContentType "application/json" -Body ($Body | ConvertTo-Json -Depth 10)
    } else {
        Invoke-RestMethod -Method $Method -Uri $Uri
    }
}

function Reset-Game {
    Write-Host "Resetting game..."
    docker-compose down
    docker-compose up -d
    Start-Sleep -Seconds 15
    Write-Host "Game reset."
}

function Wait-Turn {
    param([int]$Turn)
    Write-Host "Ending Turn $Turn..."
    Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{ playerId = "player1"; unitId = ""; orderType = "END_TURN"; payload = '""' }
    Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{ playerId = "player2"; unitId = ""; orderType = "END_TURN"; payload = '""' }
    Start-Sleep -Seconds 3 # Wait for turn processing
}

Write-Host "=== SCENARIO 1: Information Hiding ==="
# We assume game is freshly started.
Write-Host "Assigning routes..."
# Ring Bearer to Weathertop (via Bree)
Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{
    playerId = "player1"
    unitId = "ring-bearer"
    orderType = "ASSIGN_ROUTE"
    payload = '["the-shire-to-bree", "bree-to-weathertop"]'
    turn = 1
}

# Witch-King to Bree
# minas-morgul -> osgiliath -> minas-tirith -> edoras -> fords-of-isen -> tharbad -> bree
Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{
    playerId = "player2"
    unitId = "witch-king"
    orderType = "ASSIGN_ROUTE"
    payload = '["minas-morgul-to-osgiliath", "minas-tirith-to-osgiliath", "edoras-to-minas-tirith", "fords-of-isen-to-edoras", "tharbad-to-fords-of-isen", "bree-to-tharbad"]'
    turn = 1
}

for ($i = 1; $i -le 6; $i++) {
    Wait-Turn -Turn $i
}

$stateShadow = Invoke-Rest -Method Get -Uri "http://localhost:8080/state?side=SHADOW"
$rbRegion = $stateShadow."ring-bearer".currentRegion
Write-Host "Shadow sees Ring Bearer at: '$rbRegion'"
if ($rbRegion -eq "") { Write-Host "PASS: Information Hiding works." } else { Write-Host "FAIL: Region is $rbRegion" }

Write-Host "=== SCENARIO 2: Maia Dispatch ==="
Reset-Game

Write-Host "Gandalf MAIA_ABILITY on moria-to-lothlorien (Blocked by default? No, we need a blocked path)"
# Wait, are paths blocked by default?
# Units can BLOCK_PATH. Let's block a path first.
# Witch-King blocks minas-morgul-to-osgiliath
Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{
    playerId = "player2"
    unitId = "witch-king"
    orderType = "BLOCK_PATH"
    payload = '"minas-morgul-to-osgiliath"'
    turn = 1
}
Wait-Turn -Turn 1

Write-Host "Gandalf uses MaiaAbility on minas-morgul-to-osgiliath"
Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{
    playerId = "player1"
    unitId = "gandalf"
    orderType = "MAIA_ABILITY"
    payload = '"minas-morgul-to-osgiliath"'
    turn = 2
}
Wait-Turn -Turn 2
$stateFP = Invoke-Rest -Method Get -Uri "http://localhost:8080/state?side=FREE_PEOPLES"
$pathStatus = $stateFP.paths."minas-morgul-to-osgiliath".status
Write-Host "Path status after Gandalf: $pathStatus"

Write-Host "Saruman uses MaiaAbility on fords-of-isen-to-edoras"
Invoke-Rest -Method Post -Uri "http://localhost:8080/order" -Body @{
    playerId = "player2"
    unitId = "saruman"
    orderType = "MAIA_ABILITY"
    payload = '"fords-of-isen-to-edoras"'
    turn = 3
}
Wait-Turn -Turn 3
$stateFP = Invoke-Rest -Method Get -Uri "http://localhost:8080/state?side=FREE_PEOPLES"
$pathStatusS = $stateFP.paths."fords-of-isen-to-edoras".status
Write-Host "Path status after Saruman: $pathStatusS"


Write-Host "=== SCENARIO 3: Fault Tolerance ==="
# Move RB to Mount Doom... This takes 10+ turns.
# Instead of doing that, we'll just stop node-2 and verify game still processes turns.
docker stop akka-node-2
Start-Sleep -Seconds 10
Wait-Turn -Turn 4
$stateFP2 = Invoke-Rest -Method Get -Uri "http://localhost:8080/state?side=FREE_PEOPLES"
if ($stateFP2.turn -eq 4) { Write-Host "PASS: Cluster survived node death." } else { Write-Host "FAIL: Turn didn't advance." }
docker start akka-node-2
Start-Sleep -Seconds 10
Wait-Turn -Turn 5
$stateFP3 = Invoke-Rest -Method Get -Uri "http://localhost:8080/state?side=FREE_PEOPLES"
if ($stateFP3.turn -eq 5) { Write-Host "PASS: Node rejoined." } else { Write-Host "FAIL: Node didn't rejoin properly." }

Write-Host "DONE."
