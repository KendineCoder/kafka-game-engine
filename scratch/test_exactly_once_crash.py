import requests
import time
import subprocess
import json

def get_current_state():
    try:
        r = requests.get('http://localhost:8080/game/state?side=FREE_PEOPLES', timeout=1.0)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    # Fallback to node 3
    try:
        r = requests.get('http://localhost:8083/game/state?side=FREE_PEOPLES', timeout=1.0)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    return None

def main():
    print("=== STARTING AUTOMATED SCENARIO 3 FAULT-TOLERANCE & EXACTLY-ONCE TEST ===")
    
    # 1. Ensure all docker containers are up and running
    print("Ensuring all docker containers are up and running...")
    subprocess.run(["docker", "compose", "up", "-d"])
    print("Waiting 5 seconds for systems to settle...")
    time.sleep(5)
    
    # 2. Start a clean game
    print("Resetting game to clean state...")
    try:
        r = requests.post('http://localhost:8080/game/start', json={'mode': 'HVH'}, timeout=2.0)
        print(f"Start Game response: {r.status_code}")
    except Exception as e:
        print("Failed to connect to Port 8080. Trying Port 8083...")
        try:
            r = requests.post('http://localhost:8083/game/start', json={'mode': 'HVH'}, timeout=2.0)
            print(f"Start Game response (Port 8083): {r.status_code}")
        except Exception as ex:
            print("Failed to connect to Port 8083 too. Make sure Docker compose is running!")
            return

    # 2. Assign route to Frodo (7 hops from Shire to Mount Doom)
    route = [
        "the-shire-to-bree",
        "bree-to-rivendell",
        "rivendell-to-lothlorien",
        "lothlorien-to-emyn-muil",
        "emyn-muil-to-dead-marshes",
        "dead-marshes-to-mordor",
        "mordor-to-mount-doom"
    ]
    
    order = {
        'playerId': 'player1',
        'unitId': 'ring-bearer',
        'orderType': 'ASSIGN_ROUTE',
        'payload': json.dumps(route),
        'turn': 0
    }
    
    print("Assigning route to Frodo...")
    try:
        r = requests.post('http://localhost:8080/order', json=order, timeout=2.0)
        print(f"Route assigned response: {r.status_code}")
    except Exception:
        r = requests.post('http://localhost:8083/order', json=order, timeout=2.0)
        print(f"Route assigned response (Port 8083): {r.status_code}")

    # 3. Advance turns (0 to 6) to let Frodo reach Mount Doom
    for turn in range(7):
        print(f"\n--- ADVANCING TURN {turn} ---")
        
        # Submit END_TURN for both players
        try:
            p1 = requests.post('http://localhost:8080/order', json={
                'playerId': 'player1', 'unitId': 'player1', 'orderType': 'END_TURN', 'payload': '', 'turn': turn
            }, timeout=2.0)
            p2 = requests.post('http://localhost:8080/order', json={
                'playerId': 'player2', 'unitId': 'player2', 'orderType': 'END_TURN', 'payload': '', 'turn': turn
            }, timeout=2.0)
            print(f"End Turn P1: {p1.status_code}, P2: {p2.status_code}")
        except Exception:
            p1 = requests.post('http://localhost:8083/order', json={
                'playerId': 'player1', 'unitId': 'player1', 'orderType': 'END_TURN', 'payload': '', 'turn': turn
            }, timeout=2.0)
            p2 = requests.post('http://localhost:8083/order', json={
                'playerId': 'player2', 'unitId': 'player2', 'orderType': 'END_TURN', 'payload': '', 'turn': turn
            }, timeout=2.0)
            print(f"End Turn (Port 8083) P1: {p1.status_code}, P2: {p2.status_code}")
        
        # Wait for processing
        time.sleep(1.5)
        
        # Query state to check Frodo's current location
        state = get_current_state()
        if state:
            print(f"Current Turn in Engine: {state.get('turn')}, Frodo Location: {state.get('ring-bearer', {}).get('currentRegion')}")
        else:
            print("Could not fetch state.")

    # 4. We should now be at Turn 7 and Frodo should be at mount-doom
    state = get_current_state()
    current_turn = state.get('turn') if state else 7
    location = state.get('ring-bearer', {}).get('currentRegion') if state else ""
    print(f"\nFrodo is currently at: {location} (Expect: mount-doom) on Turn {current_turn}")
    
    # 5. Submit DESTROY_RING order on Turn 7
    destroy_order = {
        'playerId': 'player1',
        'unitId': 'ring-bearer',
        'orderType': 'DESTROY_RING',
        'payload': '',
        'turn': current_turn
    }
    print("Submitting DESTROY_RING order...")
    try:
        r = requests.post('http://localhost:8080/order', json=destroy_order, timeout=2.0)
        print(f"DESTROY_RING response: {r.status_code}")
    except Exception:
        r = requests.post('http://localhost:8083/order', json=destroy_order, timeout=2.0)
        print(f"DESTROY_RING response (Port 8083): {r.status_code}")

    # 6. Submit END_TURN P1
    print("Submitting P1 END_TURN...")
    try:
        requests.post('http://localhost:8080/order', json={
            'playerId': 'player1', 'unitId': 'player1', 'orderType': 'END_TURN', 'payload': '', 'turn': current_turn
        }, timeout=2.0)
    except Exception:
        requests.post('http://localhost:8083/order', json={
            'playerId': 'player1', 'unitId': 'player1', 'orderType': 'END_TURN', 'payload': '', 'turn': current_turn
        }, timeout=2.0)

    # 7. Submit END_TURN P2 and IMMEDIATELY KILL akka-node-1!
    print("Submitting P2 END_TURN & IMMEDIATELY KILLING akka-node-1...")
    
    p2_payload = {
        'playerId': 'player2', 'unitId': 'player2', 'orderType': 'END_TURN', 'payload': '', 'turn': current_turn
    }
    
    try:
        # Use a short timeout of 0.2s to trigger and exit so we can kill instantly
        requests.post('http://localhost:8080/order', json=p2_payload, timeout=0.2)
    except requests.exceptions.Timeout:
        print("End turn request timed out (this is expected because we are killing the node!)")
    except Exception:
        pass
        
    print("CRASHING NODE: docker kill akka-node-1")
    subprocess.run(["docker", "kill", "akka-node-1"])
    print("akka-node-1 has been KILLED!")

    # 8. Wait for rebalance and singleton migration to Port 8083 (akka-node-3)
    print("\nSleeping for 5 seconds to let cluster rebalance...")
    time.sleep(5)

    # 9. Query state on Port 8083 to verify that the game is over and Free Peoples won!
    print("Checking game state on backup node (Port 8083)...")
    try:
        state_8083 = requests.get('http://localhost:8083/game/state?side=FREE_PEOPLES', timeout=2.0).json()
        print(f"State on Port 8083: {state_8083}")
    except Exception as e:
        print("Failed to query Port 8083:", e)

    # 10. Start akka-node-1 back up
    print("\nRestoring node: docker start akka-node-1")
    subprocess.run(["docker", "start", "akka-node-1"])
    print("Sleeping for 5 seconds for rejoinal and recovery...")
    time.sleep(5)

    # 11. Consume game.broadcast to verify Exactly-Once
    print("\nReading Kafka game.broadcast topic to verify Exactly-Once...")
    kafka_cmd = [
        "docker", "exec", "kafka", "kafka-console-consumer",
        "--bootstrap-server", "localhost:9092",
        "--topic", "game.broadcast",
        "--from-beginning",
        "--timeout-ms", "5000"
    ]
    # Do NOT use text=True to prevent UnicodeDecodeError on Windows encoding settings!
    result = subprocess.run(kafka_cmd, capture_output=True)
    
    stdout_decoded = result.stdout.decode('utf-8', errors='ignore') if result.stdout else ""
    lines = stdout_decoded.strip().split("\n")
    game_over_events = [line for line in lines if "GameOver" in line]
    
    print("\n=== KAFKA BROADCAST EVENTS ===")
    for event in game_over_events:
        print(event)
        
    print(f"\nNumber of GameOver events: {len(game_over_events)}")
    if len(game_over_events) == 1:
        print("✅ SUCCESS: Exactly-Once guarantee verified! GameOver was written exactly once.")
    else:
        print(f"❌ FAILURE: Expected 1 GameOver event, found {len(game_over_events)}.")

if __name__ == '__main__':
    main()
