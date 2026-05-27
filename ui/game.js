document.addEventListener('DOMContentLoaded', () => {
    // Record original path styles (color, width, dasharray) to preserve them when status changes
    const originalPathStyles = {};
    document.querySelectorAll('line[id^="path-"]').forEach(line => {
        originalPathStyles[line.id] = {
            stroke: line.getAttribute('stroke') || '#888',
            width: line.getAttribute('stroke-width') || '3',
            dash: line.getAttribute('stroke-dasharray') || null
        };
    });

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
        
        const side = playerSideSelect.value;
        
        // Fetch current server state first to synchronize turn
        fetch(`http://localhost:8080/game/state?side=${side}`)
            .then(res => res.json())
            .then(state => {
                if (state && typeof state.turn !== 'undefined') {
                    currentTurn = state.turn;
                    turnDisplay.innerText = currentTurn;
                    logEvent('System', `Synchronized with server. Current Turn: ${currentTurn}`);
                    
                    // Trigger unit selection update to refresh available orders for this turn
                    updateUnitSelection();
                }
            })
            .catch(err => {
                console.error("Failed to sync state on connect:", err);
                logEvent('Error', 'Failed to synchronize turn with server');
            });

        const url = `http://localhost:8080/events?side=${side}`;
        
        // Real SSE Connection
        eventSource = new EventSource(url);
        eventSource.onmessage = (e) => {
            try {
                if (!e.data || e.data.trim() === '') return;
                const event = JSON.parse(e.data);
                handleEvent(event);
            } catch (err) {
                console.error("Failed to parse SSE data:", err, e.data);
            }
        };
        
        eventSource.onerror = (e) => {
            console.error("SSE error:", e);
        };
    }

    function handleEvent(event) {
        if (!event || !event.type || event.type === 'noop' || event.type === 'undefined') {
            return;
        }

        if (event.turn) {
            currentTurn = event.turn;
            turnDisplay.innerText = currentTurn;
        }

        switch(event.type) {
            case 'WorldStateSnapshot':
                logEvent('System', 'World state updated');
                if (event.data && event.data.ringBearer && event.data.ringBearer.trueRegion) {
                    moveUnitIconOnMap('ring-bearer', event.data.ringBearer.trueRegion);
                }
                // Restore path colors from snapshot
                if (event.data && event.data.paths) {
                    Object.entries(event.data.paths).forEach(([pid, pstate]) => {
                        const status = (pstate && (pstate.status || pstate.pathStatus)) || 'OPEN';
                        updatePathLineColor(pid, status);
                    });
                }
                break;
            case 'RegionCaptured':
                logEvent('Combat', `Region ${event.region} was captured!`);
                const node = document.getElementById(`node-${event.region}`);
                if (node) {
                    node.classList.remove('neutral', 'free-peoples', 'shadow');
                    node.classList.add(event.newClass);
                }
                break;
            case 'BattleResolved':
                if (event.attackerWon) {
                    logEvent('Combat', `Attacker won at ${event.region}! (ATK: ${event.attackerStrength} vs DEF: ${event.defenderStrength})`);
                } else {
                    logEvent('Combat', `Defender repelled attack at ${event.region}. (ATK: ${event.attackerStrength} vs DEF: ${event.defenderStrength})`);
                }
                break;
            case 'GameOver':
                winnerDisplay.style.display = 'inline';
                winnerDisplay.innerText = `Game Over! Winner: ${event.winner} (${event.cause})`;
                logEvent('System', `GAME OVER. Winner: ${event.winner}`);
                break;
            case 'RingBearerDetected':
                logEvent('Alert', `Ring Bearer Detected at ${event.regionId}!`);
                moveUnitIconOnMap('ring-bearer', event.regionId);
                const frodoIcon = document.getElementById('icon-ring-bearer');
                if (frodoIcon) frodoIcon.style.display = 'block';
                break;
            case 'RingBearerSpotted':
                logEvent('Alert', `Ring Bearer Spotted on path ${event.pathId}!`);
                break;
            case 'RingBearerMoved':
                logEvent('System', `Ring Bearer moved to ${event.region || event.trueRegion || event.toRegion || event.to}`);
                moveUnitIconOnMap('ring-bearer', event.region || event.trueRegion || event.toRegion || event.to);
                if (document.getElementById('unit-select').value === 'ring-bearer') {
                    updateSelectedUnitLocation();
                }
                break;
            case 'UnitMoved':
                const targetRegion = event.region || event.toRegion || event.to;
                logEvent('System', `Unit ${event.unitId} moved to ${targetRegion}`);
                moveUnitIconOnMap(event.unitId, targetRegion);
                if (document.getElementById('unit-select').value === event.unitId) {
                    updateSelectedUnitLocation();
                }
                break;
            case 'PathStatusChanged':
                const changedPathId = event.pathId || event.path;
                const changedStatus = event.status || event.newStatus;
                logEvent('System', `Path ${changedPathId} status → ${changedStatus}`);
                updatePathLineColor(changedPathId, changedStatus);
                break;
            case 'PathCorrupted':
                const corruptedPathId = event.pathId || event.path;
                logEvent('Alert', `⚠️ Path ${corruptedPathId} was PERMANENTLY CORRUPTED by Saruman!`);
                updatePathLineColor(corruptedPathId, 'CORRUPTED');
                break;
            case 'RouteBlocked':
                logEvent('System', `🚫 Unit ${event.unitId} route blocked at path ${event.pathId || event.path}!`);
                updatePathLineColor(event.pathId || event.path, 'BLOCKED');
                break;
            case 'RouteCompromised':
                logEvent('Alert', `⚠️ Unit ${event.unitId} route compromised on path ${event.pathId || event.path}!`);
                break;
            case 'RouteComplete':
                logEvent('System', `🎉 Unit ${event.unitId} has completed its route!`);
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
        logEvent('System', 'Restarting backend system...');
        
        // Reset local UI state
        currentTurn = 0;
        turnDisplay.innerText = "0";
        Object.keys(unitDb).forEach(uId => {
            const u = unitDb[uId];
            if (u.startRegion) {
                moveUnitIconOnMap(uId, u.startRegion);
            }
        });
        playerSideSelect.dispatchEvent(new Event('change'));
        if (eventSource) {
            eventSource.close();
            eventSource = null;
        }

        fetch('http://localhost:8090/reset', {
            method: 'POST'
        })
        .then(res => res.json())
        .then(data => {
            logEvent('System', 'System reset initiated. Please wait 15-20 seconds for the backend to come online.');
            logEvent('System', 'A new game session will be connected automatically when ready...');
            
            setTimeout(() => {
                logEvent('System', 'Connecting to new game session...');
                connectSSE();
                fetch('http://localhost:8080/game/start', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ mode: 'HVH' })
                });
            }, 20000);
        })
        .catch(err => {
            logEvent('Error', 'Failed to trigger reset. Is the reset-server.js running on port 8090?');
            logEvent('System', 'Fallback: Connecting to existing game session...');
            connectSSE();
        });
    });

    const connectBtn = document.getElementById('connect-btn');
    if (connectBtn) {
        connectBtn.addEventListener('click', () => {
            logEvent('System', 'Connecting to existing game session...');
            connectSSE();
            fetch('http://localhost:8080/game/start', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ mode: 'HVH' })
            }).then(res => {
                if(res.ok) logEvent('System', 'Game session attached.');
            }).catch(err => logEvent('Error', 'Failed to reach backend API.'));
        });
    }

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
        unitSelect.dispatchEvent(new Event('change'));
    }

    unitSelect.addEventListener('change', () => {
        const side = playerSideSelect.value;
        const playerId = side === 'FREE_PEOPLES' ? 'player1' : 'player2';
        const unitId = unitSelect.value;
        if (!unitId) return;

        fetch(`http://localhost:8080/orders/available?unitId=${unitId}&playerId=${playerId}`)
            .then(res => res.json())
            .then(orders => {
                orderTypeSelect.innerHTML = '';
                if (orders.length === 0) {
                    const opt = document.createElement('option');
                    opt.value = "";
                    opt.textContent = "No Orders Available";
                    orderTypeSelect.appendChild(opt);
                } else {
                    orders.forEach(o => {
                        const opt = document.createElement('option');
                        opt.value = o;
                        opt.textContent = o;
                        orderTypeSelect.appendChild(opt);
                    });
                }
                orderTypeSelect.dispatchEvent(new Event('change'));
            }).catch(e => {
                console.error("Failed to fetch available orders", e);
                orderTypeSelect.innerHTML = '<option value="">Error fetching orders</option>';
            });
    });

    playerSideSelect.addEventListener('change', () => {
        updateUnitSelection();
        const frodoIcon = document.getElementById('icon-ring-bearer');
        if (frodoIcon) {
            frodoIcon.style.display = playerSideSelect.value === 'SHADOW' ? 'none' : 'block';
        }
        connectSSE(); // Automatically reconnect and synchronize state for the new side
    });
    updateUnitSelection(); // Initial call

    // --- COMBAT SIMULATION DATA (Client-Side Mock for Demo) ---
    const unitDb = {
        "ring-bearer": { name: "Frodo", side: "FREE_PEOPLES", startRegion: "the-shire" },
        "aragorn": { name: "Aragorn", side: "FREE_PEOPLES", startRegion: "bree" },
        "gandalf": { name: "Gandalf", side: "FREE_PEOPLES", startRegion: "rivendell" },
        "legolas": { name: "Legolas", side: "FREE_PEOPLES", startRegion: "rivendell" },
        "gimli": { name: "Gimli", side: "FREE_PEOPLES", startRegion: "rivendell" },
        "rohan-cavalry": { name: "Rohan Cavalry", side: "FREE_PEOPLES", startRegion: "edoras" },
        "gondor-army": { name: "Gondor Army", side: "FREE_PEOPLES", startRegion: "minas-tirith" },
        "witch-king": { name: "The Witch-King", side: "SHADOW", startRegion: "minas-morgul" },
        "nazgul-2": { name: "Nazgul 2", side: "SHADOW", startRegion: "minas-morgul" },
        "nazgul-3": { name: "Nazgul 3", side: "SHADOW", startRegion: "minas-morgul" },
        "saruman": { name: "Saruman", side: "SHADOW", startRegion: "isengard" },
        "uruk-hai-legion": { name: "Uruk-hai Legion", side: "SHADOW", startRegion: "isengard" },
        "sauron": { name: "Sauron", side: "SHADOW", startRegion: "mordor" }
    };

    const regionDb = {
        "minas-tirith": { terrain: "FORTRESS", defPower: 5, fortified: true }, // GondorArmy 5 + Fortified 2 = 7 base
        "isengard": { terrain: "FORTRESS", defPower: 5, fortified: false }, // UrukHai 5
        "weathertop": { terrain: "MOUNTAINS", defPower: 1, fortified: false },
        "rivendell": { terrain: "MOUNTAINS", defPower: 3, fortified: false }
    };

    orderForm.addEventListener('submit', (e) => {
        e.preventDefault();
        
        const side = playerSideSelect.value;
        const unitId = document.getElementById('unit-select').value;
        const orderType = document.getElementById('order-type').value;
        let payload = document.getElementById('payload-input').value;
        if (orderType === 'ASSIGN_ROUTE' || orderType === 'REDIRECT_UNIT') {
            const src = document.getElementById('route-source').value;
            const tgt = document.getElementById('route-target').value;
            
            const adjacency = {};
            paths.forEach(p => {
                const parts = p.split('-to-');
                if(!adjacency[parts[0]]) adjacency[parts[0]] = [];
                if(!adjacency[parts[1]]) adjacency[parts[1]] = [];
                adjacency[parts[0]].push(parts[1]);
                adjacency[parts[1]].push(parts[0]);
            });
            
            let queue = [[src]];
            let visited = new Set([src]);
            let foundPath = null;
            while(queue.length > 0) {
                let currentPath = queue.shift();
                let currentRegion = currentPath[currentPath.length - 1];
                if(currentRegion === tgt) {
                    foundPath = currentPath;
                    break;
                }
                if(adjacency[currentRegion]) {
                    for(let neighbor of adjacency[currentRegion]) {
                        if(!visited.has(neighbor)) {
                            visited.add(neighbor);
                            queue.push([...currentPath, neighbor]);
                        }
                    }
                }
            }
            if(foundPath && foundPath.length > 1) {
                let pathIds = [];
                for(let i=0; i<foundPath.length-1; i++) {
                    pathIds.push(foundPath[i] + "-to-" + foundPath[i+1]);
                }
                payload = JSON.stringify(pathIds);
            } else {
                payload = `["${src}-to-${tgt}"]`;
            }
        }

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
                
                if (orderType === 'ATTACK_REGION' && payload) {
                    logEvent('System', 'Order buffered. Waiting for END_TURN to resolve battle.');
                }
            } else {
                res.text().then(body => {
                    logEvent('Error', `Order rejected [${res.status}]: ${body || 'unknown error'}`);
                });
            }
        })
        .catch(err => logEvent('Error', 'Failed to submit order'));
    });

    const endTurnBtn = document.getElementById('end-turn-btn');
    if (endTurnBtn) {
        endTurnBtn.addEventListener('click', () => {
            const side = playerSideSelect.value;
            const playerId = side === 'FREE_PEOPLES' ? 'player1' : 'player2';
            
            const order = {
                playerId,
                unitId: "system",
                orderType: "END_TURN",
                payload: "none",
                turn: currentTurn
            };

            fetch('http://localhost:8080/order', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(order)
            })
            .then(res => {
                if (res.ok) {
                    logEvent('System', 'End Turn submitted. Switch to the other side and click End Turn to advance the round!');
                } else {
                    logEvent('Error', 'Failed to end turn');
                }
            })
            .catch(err => logEvent('Error', 'Failed to communicate with server'));
        });
    }

    // --- MAP VISUALIZATION (Nodes and Edges) ---
    const refreshAnalysisBtn = document.getElementById('refresh-analysis');
    const analysisResults = document.getElementById('analysis-results');

    refreshAnalysisBtn.addEventListener('click', () => {
        const side = playerSideSelect.value;
        const endpoint = side === 'FREE_PEOPLES' ? 'http://localhost:8080/analysis/routes' : 'http://localhost:8080/analysis/intercept';
        
        analysisResults.innerHTML = "<em>Loading analysis...</em>";
        
        fetch(endpoint)
            .then(res => res.json())
            .then(data => {
                let html = '<ul>';
                if (side === 'FREE_PEOPLES' && data.routes) {
                    data.routes.forEach(r => {
                        html += `<li style="margin-bottom: 5px;">
                            <strong>${r.name}</strong><br>
                            Risk Score: <span style="color:red">${r.riskScore}</span> 
                            (Blocked: ${r.blockedPaths}, Nazgul: ${r.nazgulProximity})
                        </li>`;
                    });
                } else if (side === 'SHADOW' && data.intercepts) {
                    data.intercepts.forEach(i => {
                        html += `<li style="margin-bottom: 5px;">
                            <strong>${i.nazgul}</strong> on ${i.route}<br>
                            Intercept Window: ${i.interceptWindow} turns<br>
                            Success Prob: <span style="color:red">${(i.score * 100).toFixed(0)}%</span>
                        </li>`;
                    });
                } else {
                    html += `<li>No data available</li>`;
                }
                html += '</ul>';
                analysisResults.innerHTML = html;
            })
            .catch(err => {
                analysisResults.innerHTML = "<span style='color:red'>Error loading analysis from backend</span>";
                console.error(err);
            });
    });
    
    // LISTEN TO BROADCASTS FROM OTHER TABS (Simulating SSE)
    window.addEventListener('storage', (e) => {
        if (e.key === 'game_broadcast_event' && e.newValue) {
            const event = JSON.parse(e.newValue);
            if (event.type === 'RegionCaptured') {
                const nodeEl = document.getElementById(`node-${event.region}`);
                if (nodeEl) {
                    nodeEl.setAttribute('class', `map-node ${event.newClass}`);
                    logEvent('Broadcast', `Backend update: ${event.region.toUpperCase()} captured!`);
                }
            }
        }
    });

    // Dynamically populate payload dropdown based on order type
    const orderTypeSelect = document.getElementById('order-type');
    const payloadSelect = document.getElementById('payload-input');
    const unitSelectDropdown = document.getElementById('unit-select');
    
    // Store original options
    const originalOrderOptions = Array.from(orderTypeSelect.options);

    unitSelectDropdown.addEventListener('change', () => {
        const unitId = unitSelectDropdown.value;
        const currentSelectedOrder = orderTypeSelect.value;
        
        orderTypeSelect.innerHTML = '';
        originalOrderOptions.forEach(opt => {
            // Only Gandalf and Saruman get MAIA_ABILITY
            if (opt.value === 'MAIA_ABILITY' && unitId !== 'gandalf' && unitId !== 'saruman') {
                return; // Skip
            }
            // Only Nazgul gets BLOCK_PATH, SEARCH_PATH, DEPLOY_NAZGUL
            if ((opt.value === 'BLOCK_PATH' || opt.value === 'SEARCH_PATH' || opt.value === 'DEPLOY_NAZGUL') && !unitId.includes('nazgul') && unitId !== 'witch-king') {
                return; // Skip
            }
            // Only Frodo gets DESTROY_RING
            if (opt.value === 'DESTROY_RING' && unitId !== 'ring-bearer') {
                return; // Skip
            }
            // Only Gondor gets FORTIFY_REGION
            if (opt.value === 'FORTIFY_REGION' && unitId !== 'gondor-army') {
                return; // Skip
            }
            orderTypeSelect.appendChild(opt.cloneNode(true));
        });

        // Ensure a valid option is selected after filtering
        if (Array.from(orderTypeSelect.options).some(o => o.value === currentSelectedOrder)) {
            orderTypeSelect.value = currentSelectedOrder;
        } else {
            orderTypeSelect.selectedIndex = 0;
        }
        orderTypeSelect.dispatchEvent(new Event('change'));
    });
    
    const regions = [
        "the-shire", "bree", "tharbad", "weathertop", "rivendell", "fangorn",
        "fords-of-isen", "rohan-plains", "moria", "helms-deep", "isengard", "edoras", 
        "lothlorien", "dead-marshes", "emyn-muil", "minas-tirith", "ithilien",
        "osgiliath", "minas-morgul", "cirith-ungol", "mordor", "mount-doom"
    ];
    
        const paths = [
        "the-shire-to-bree", "bree-to-weathertop", "bree-to-rivendell", "bree-to-tharbad",
        "the-shire-to-tharbad", "weathertop-to-rivendell", "rivendell-to-moria", "rivendell-to-lothlorien",
        "moria-to-lothlorien", "lothlorien-to-emyn-muil", "lothlorien-to-rohan-plains", "rohan-plains-to-fangorn",
        "rohan-plains-to-edoras", "rohan-plains-to-minas-tirith", "fangorn-to-isengard", "isengard-to-rohan-plains",
        "tharbad-to-fords-of-isen", "fords-of-isen-to-isengard", "fords-of-isen-to-helms-deep", "fords-of-isen-to-edoras",
        "edoras-to-helms-deep", "helms-deep-to-isengard", "edoras-to-minas-tirith", "emyn-muil-to-dead-marshes",
        "emyn-muil-to-ithilien", "dead-marshes-to-ithilien", "dead-marshes-to-mordor", "ithilien-to-minas-tirith",
        "ithilien-to-osgiliath", "ithilien-to-cirith-ungol", "minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul",
        "minas-morgul-to-cirith-ungol", "minas-morgul-to-mordor", "cirith-ungol-to-mordor", "cirith-ungol-to-mount-doom",
        "mordor-to-mount-doom"
    ];

    const routeContainer = document.getElementById('route-select-container');
    const sourceSelect = document.getElementById('route-source');
    const targetSelect = document.getElementById('route-target');
    
    // Populate source and target
    regions.forEach(r => {
        let optS = document.createElement('option');
        optS.value = r; optS.text = r;
        sourceSelect.appendChild(optS);
        
        let optT = document.createElement('option');
        optT.value = r; optT.text = r;
        targetSelect.appendChild(optT);
    });
    
    orderTypeSelect.addEventListener('change', (e) => {
        const type = e.target.value;
        payloadSelect.innerHTML = ''; // clear current options
        
        if (type === 'ASSIGN_ROUTE' || type === 'REDIRECT_UNIT') {
            payloadSelect.style.display = 'none';
            if (routeContainer) routeContainer.style.display = 'flex';
            // Auto-set route-source to unit's current region
            const unitId = unitSelectDropdown.value;
            if (unitId) {
                fetch(`http://localhost:8080/unit/state?unitId=${unitId}`)
                    .then(r => r.json())
                    .then(data => {
                        if (data.region) {
                            sourceSelect.value = data.region;
                        } else {
                            // fallback to unitDb startRegion
                            const info = unitDb[unitId];
                            if (info && info.startRegion) sourceSelect.value = info.startRegion;
                        }
                    })
                    .catch(() => {
                        // fallback to unitDb startRegion
                        const info = unitDb[unitId];
                        if (info && info.startRegion) sourceSelect.value = info.startRegion;
                    });
            }
        } else {
            payloadSelect.style.display = 'block';
            if (routeContainer) routeContainer.style.display = 'none';
            if (type === 'MAIA_ABILITY' || type === 'BLOCK_PATH' || type === 'SEARCH_PATH') {
                // Fetch unit's current region and show only adjacent paths
                const unitId = unitSelectDropdown.value;
                payloadSelect.innerHTML = '<option value="">⏳ Loading adjacent paths...</option>';
                fetch(`http://localhost:8080/unit/state?unitId=${unitId}`)
                    .then(r => r.json())
                    .then(data => {
                        payloadSelect.innerHTML = '';
                        const adjacentPaths = (data.adjacentPaths && data.adjacentPaths.length > 0)
                            ? data.adjacentPaths
                            : paths; // fallback to all paths if no data
                        adjacentPaths.forEach(p => {
                            let opt = document.createElement('option');
                            opt.value = p;
                            opt.text = `Path: ${p}`;
                            payloadSelect.appendChild(opt);
                        });
                        if (data.region) {
                            payloadSelect.title = `Unit at: ${data.region} | Status: ${data.status}`;
                        }
                    })
                    .catch(() => {
                        // Fallback: show all paths
                        payloadSelect.innerHTML = '';
                        paths.forEach(p => {
                            let opt = document.createElement('option');
                            opt.value = p;
                            opt.text = 'Path: ' + p;
                            payloadSelect.appendChild(opt);
                        });
                    });
            } else if (type === 'DESTROY_RING') {
                let opt = document.createElement('option');
                opt.value = "";
                opt.text = "None needed for DESTROY_RING";
                payloadSelect.appendChild(opt);
            } else {
                // Region based: ATTACK_REGION, REINFORCE_REGION, FORTIFY_REGION, DEPLOY_NAZGUL
                regions.forEach(r => {
                    let opt = document.createElement('option');
                    opt.value = r;
                    opt.text = "Region: " + r;
                    payloadSelect.appendChild(opt);
                });
            }
        }
    });
    // Trigger initial updates
    unitSelectDropdown.dispatchEvent(new Event('change'));
    orderTypeSelect.dispatchEvent(new Event('change'));

    // Path Status Color Updates
    function updatePathLineColor(pathId, status) {
        if (!pathId) return;
        // Try both canonical and reversed path IDs
        let lineEl = document.getElementById(`path-${pathId}`);
        if (!lineEl) {
            const parts = pathId.split('-to-');
            if (parts.length === 2) {
                lineEl = document.getElementById(`path-${parts[1]}-to-${parts[0]}`);
            }
        }
        if (!lineEl) return;

        const original = originalPathStyles[lineEl.id] || { stroke: '#888', width: '3', dash: null };

        const colorMap = {
            'BLOCKED':          { stroke: '#e74c3c', width: '5', dash: original.dash || 'none' },
            'TEMPORARILY_OPEN': { stroke: '#3498db', width: '5', dash: '6,3' },
            'THREATENED':       { stroke: '#f39c12', width: '4', dash: '4,4' },
            'CORRUPTED':        { stroke: '#8e44ad', width: '5', dash: '4,2' },
            'OPEN':             { stroke: original.stroke, width: original.width, dash: original.dash }
        };

        const style = colorMap[status] || colorMap['OPEN'];
        lineEl.setAttribute('stroke', style.stroke);
        lineEl.setAttribute('stroke-width', style.width);
        if (style.dash && style.dash !== 'none') {
            lineEl.setAttribute('stroke-dasharray', style.dash);
        } else {
            lineEl.removeAttribute('stroke-dasharray');
        }
    }

    // Map UI - Drawing Units
    const unitPositions = {}; // Track dynamic unit locations

    window.moveUnitIconOnMap = function(unitId, regionId) {
        unitPositions[unitId] = regionId; // Update local state
        const unitsLayer = document.getElementById('units');
        const regionNode = document.getElementById(`node-${regionId}`);
        if (!unitsLayer || !regionNode) return;

        // Get coordinates of the region
        const transformStr = regionNode.getAttribute('transform');
        if (!transformStr) return;
        
        let existingUnit = document.getElementById(`icon-${unitId}`);
        if (!existingUnit) {
            existingUnit = document.createElementNS("http://www.w3.org/2000/svg", "g");
            existingUnit.setAttribute('id', `icon-${unitId}`);
            
            const circle = document.createElementNS("http://www.w3.org/2000/svg", "circle");
            circle.setAttribute('r', '12');
            circle.setAttribute('stroke', '#fff');
            circle.setAttribute('stroke-width', '2');
            
            // Set colors based on unit side (roughly parsing unitDb)
            const unitInfo = unitDb[unitId];
            if (unitInfo && unitInfo.side === "FREE_PEOPLES") {
                circle.setAttribute('fill', '#4b7bec'); // Light Blue
            } else {
                circle.setAttribute('fill', '#eb3b5a'); // Red
            }

            const text = document.createElementNS("http://www.w3.org/2000/svg", "text");
            text.setAttribute('y', '4');
            text.setAttribute('font-size', '12');
            text.setAttribute('font-weight', 'bold');
            text.setAttribute('fill', '#fff');
            text.setAttribute('text-anchor', 'middle');
            
            // Short initial for icon
            let initial = "?";
            if (unitInfo) {
                initial = unitInfo.name.charAt(0);
            } else if (unitId.includes("aragorn")) initial = "A";
            else if (unitId.includes("frodo")) initial = "F";
            else if (unitId.includes("gandalf")) initial = "G";
            else if (unitId.includes("nazgul")) initial = "N";
            else if (unitId.includes("saruman")) initial = "S";
            else if (unitId.includes("uruk")) initial = "U";
            
            text.textContent = initial;

            existingUnit.appendChild(circle);
            existingUnit.appendChild(text);
            unitsLayer.appendChild(existingUnit);
            
            // Add hover tooltip (basic title)
            const title = document.createElementNS("http://www.w3.org/2000/svg", "title");
            title.textContent = unitInfo ? unitInfo.name : unitId;
            existingUnit.appendChild(title);
        }

        // Add a slight offset so units don't perfectly overlap if multiple in same region
        const offset = (unitsLayer.children.length % 4) * 12;
        
        // Transform coordinates
        const coords = transformStr.replace('translate(', '').replace(')', '').split(',');
        const targetX = parseFloat(coords[0]) + offset - 15;
        const targetY = parseFloat(coords[1]) + offset - 15;
        
        // Animate movement (using CSS transition if possible, or just jump for SVG)
        existingUnit.setAttribute('transform', `translate(${targetX}, ${targetY})`);
        
        // Update selected unit text if this is the currently selected unit
        updateSelectedUnitLocation();
    };

    // Update location text
    function updateSelectedUnitLocation() {
        const uId = document.getElementById('unit-select').value;
        const locSpan = document.getElementById('selected-unit-location');
        if (!locSpan) {
            // Create location span if it doesn't exist
            const label = document.querySelector('label[for="unit-select"]');
            if (label) {
                const span = document.createElement('span');
                span.id = 'selected-unit-location';
                span.style.display = 'block';
                span.style.fontSize = '12px';
                span.style.color = '#888';
                span.style.marginTop = '4px';
                label.parentNode.insertBefore(span, document.getElementById('unit-select').nextSibling);
            }
        }
        
        const span = document.getElementById('selected-unit-location');
        if (span) {
            if (uId && unitPositions[uId]) {
                span.textContent = `Current Location: ${unitPositions[uId].toUpperCase()}`;
            } else if (uId) {
                span.textContent = `Current Location: Unknown (Assuming ${unitDb[uId]?.startRegion?.toUpperCase() || 'unknown'})`;
            } else {
                span.textContent = '';
            }
        }
    }

    document.getElementById('unit-select').addEventListener('change', updateSelectedUnitLocation);

    // Initialize map icons based on initial DB config
    Object.keys(unitDb).forEach(uId => {
        const u = unitDb[uId];
        if (u.startRegion) {
            moveUnitIconOnMap(uId, u.startRegion);
        }
    });
    playerSideSelect.dispatchEvent(new Event('change'));

    // Initial setup
    logEvent('System', 'UI Initialized. Waiting to start game...');
});
