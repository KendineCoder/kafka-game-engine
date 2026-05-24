# Test Script for Demo Scenarios

echo "=== Scenario 1: Information Hiding ==="
# Move Ring Bearer to weathertop
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p1", "unitId":"frodo-1", "orderType":"MOVE_UNIT", "payload":"weathertop", "turn":1}'
Start-Sleep -Seconds 1

# Move Witch-King to bree
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p2", "unitId":"witch-king-1", "orderType":"MOVE_UNIT", "payload":"bree", "turn":1}'
Start-Sleep -Seconds 1

# Check State for Dark Side
$darkState = Invoke-RestMethod -Uri "http://localhost:8080/game/state?side=SHADOW"
echo "Dark Side State:"
echo ($darkState | ConvertTo-Json -Depth 5)

# Check State for Light Side
$lightState = Invoke-RestMethod -Uri "http://localhost:8080/game/state?side=FREE_PEOPLES"
echo "Light Side State:"
echo ($lightState | ConvertTo-Json -Depth 5)

echo ""
echo "=== Scenario 2: Maia Dispatch ==="
# Gandalf opens blocked path
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p1", "unitId":"gandalf-1", "orderType":"MAIA_ABILITY", "payload":"fords-of-isen-to-edoras", "turn":2}'

# Saruman corrupts path
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p2", "unitId":"saruman-1", "orderType":"MAIA_ABILITY", "payload":"minas-tirith-to-osgiliath", "turn":2}'

# Move Fellowship Guard and test Nazgul block
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p1", "unitId":"fellowship-guard-1", "orderType":"MOVE_UNIT", "payload":"edoras", "turn":2}'
Start-Sleep -Seconds 1

Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p2", "unitId":"nazgul-1", "orderType":"BLOCK_PATH", "payload":"fords-of-isen-to-edoras", "turn":2}'

echo "Scenario 2 inputs dispatched."
echo ""
echo "=== Scenario 3: Destroy Ring & Fault Tolerance ==="
Invoke-RestMethod -Uri http://localhost:8080/order -Method Post -ContentType "application/json" -Body '{"playerId":"p1", "unitId":"frodo-1", "orderType":"DESTROY_RING", "payload":"", "turn":3}'
echo "Destroy Ring submitted. GameOver should be broadcasted to Kafka exactly once."
