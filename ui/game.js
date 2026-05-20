document.addEventListener('DOMContentLoaded', () => {
    const startBtn = document.getElementById('start-btn');
    const orderForm = document.getElementById('order-form');
    const playerSideSelect = document.getElementById('player-side');
    const logList = document.getElementById('log-list');
    const turnDisplay = document.getElementById('turn-display');
    const winnerDisplay = document.getElementById('winner-display');
    
    let currentTurn = 0;
    let eventSource = null;

    // Connect to SSE
    function connectSSE() {
        if (eventSource) eventSource.close();
        
        // In a real implementation, the URL would be configured to point to the Akka HTTP server
        const side = playerSideSelect.value;
        const url = `http://localhost:8080/events?side=${side}`;
        
        // Mocking SSE for the skeleton
        logEvent('System', `Connecting to SSE for ${side}...`);
        
        // Uncomment when backend is running
        /*
        eventSource = new EventSource(url);
        eventSource.onmessage = (e) => {
            const event = JSON.parse(e.data);
            handleEvent(event);
        };
        */
    }

    function handleEvent(event) {
        if (event.turn) {
            currentTurn = event.turn;
            turnDisplay.innerText = currentTurn;
        }

        switch(event.type) {
            case 'WorldStateSnapshot':
                logEvent('System', 'World state updated');
                // Re-render map and units here
                break;
            case 'GameOver':
                winnerDisplay.style.display = 'inline';
                winnerDisplay.innerText = `Game Over! Winner: ${event.winner} (${event.cause})`;
                logEvent('System', `GAME OVER. Winner: ${event.winner}`);
                break;
            case 'RingBearerDetected':
                logEvent('Alert', `Ring Bearer Detected at ${event.regionId}!`);
                break;
            case 'RingBearerSpotted':
                logEvent('Alert', `Ring Bearer Spotted on path ${event.pathId}!`);
                break;
            default:
                logEvent('Event', event.type);
        }
    }

    function logEvent(source, message) {
        const li = document.createElement('li');
        const time = new Date().toLocaleTimeString();
        li.innerHTML = `<span class="log-time">[${time}]</span> <strong>${source}:</strong> ${message}`;
        logList.prepend(li);
    }

    startBtn.addEventListener('click', () => {
        const mode = 'HVH';
        fetch('http://localhost:8080/game/start', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ mode })
        })
        .then(res => res.text())
        .then(msg => {
            logEvent('System', msg);
            connectSSE();
        })
        .catch(err => logEvent('Error', 'Failed to start game. Is backend running?'));
    });

    // Filter units based on player side
    const unitSelect = document.getElementById('unit-select');
    const unitOptGroups = Array.from(unitSelect.querySelectorAll('optgroup'));
    
    function updateUnitSelection() {
        const side = playerSideSelect.value;
        unitSelect.innerHTML = ''; // Clear current options
        
        unitOptGroups.forEach(group => {
            if ((side === 'FREE_PEOPLES' && group.label.includes('Light')) || 
                (side === 'SHADOW' && group.label.includes('Dark'))) {
                unitSelect.appendChild(group.cloneNode(true));
            }
        });
    }

    playerSideSelect.addEventListener('change', updateUnitSelection);
    updateUnitSelection(); // Initial call

    orderForm.addEventListener('submit', (e) => {
        e.preventDefault();
        
        const side = playerSideSelect.value;
        const unitId = document.getElementById('unit-select').value;
        const orderType = document.getElementById('order-type').value;
        const payload = document.getElementById('payload-input').value;

        // Determine playerId from side (simplified)
        const playerId = side === 'FREE_PEOPLES' ? 'player1' : 'player2';

        const order = {
            playerId,
            unitId,
            orderType,
            payload,
            turn: currentTurn
        };

        fetch('http://localhost:8080/order', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(order)
        })
        .then(res => {
            if (res.ok) {
                logEvent('Action', `Order ${orderType} submitted for ${unitId || 'unknown'}`);
                
                // MOCK DYNAMIC MAP: If attacking a region, simulate capture after 2 seconds
                if (orderType === 'ATTACK_REGION' && payload) {
                    const targetNodeId = payload.replace(/"/g, '').trim(); // e.g., "isengard"
                    const nodeEl = document.getElementById(`node-${targetNodeId}`);
                    
                    if (nodeEl) {
                        logEvent('System', `Simulating battle at ${targetNodeId}...`);
                        setTimeout(() => {
                            const newClass = side === 'FREE_PEOPLES' ? 'free-peoples' : 'shadow';
                            nodeEl.className = `map-node ${newClass}`;
                            logEvent('Success', `${targetNodeId.toUpperCase()} has been captured by ${side}!`);
                            
                            // BROADCAST TO OTHER TABS (Simulating backend SSE broadcast)
                            localStorage.setItem('game_broadcast_event', JSON.stringify({
                                type: 'RegionCaptured',
                                region: targetNodeId,
                                newClass: newClass,
                                time: Date.now()
                            }));
                        }, 2000);
                    }
                }
            } else {
                logEvent('Error', `Order failed with status ${res.status}`);
            }
        })
        .catch(err => logEvent('Error', 'Failed to submit order'));
    });
    
    // LISTEN TO BROADCASTS FROM OTHER TABS (Simulating SSE)
    window.addEventListener('storage', (e) => {
        if (e.key === 'game_broadcast_event' && e.newValue) {
            const event = JSON.parse(e.newValue);
            if (event.type === 'RegionCaptured') {
                const nodeEl = document.getElementById(`node-${event.region}`);
                if (nodeEl) {
                    nodeEl.className = `map-node ${event.newClass}`;
                    logEvent('Broadcast', `Backend update: ${event.region.toUpperCase()} captured!`);
                }
            }
        }
    });

    // Auto-fill payload for easier testing
    const orderTypeSelect = document.getElementById('order-type');
    const payloadInput = document.getElementById('payload-input');
    orderTypeSelect.addEventListener('change', (e) => {
        const type = e.target.value;
        if(type === 'ASSIGN_ROUTE') payloadInput.value = '["shire-bree", "bree-rivendell"]';
        else if(type === 'BLOCK_PATH') payloadInput.value = '"shire-bree"';
        else if(type === 'ATTACK_REGION') payloadInput.value = '"isengard"';
        else payloadInput.value = '';
    });
    // Trigger once to set initial value
    orderTypeSelect.dispatchEvent(new Event('change'));

    // Initial setup
    logEvent('System', 'UI Initialized. Waiting to start game...');
});
