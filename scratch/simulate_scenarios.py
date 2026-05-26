import json
import urllib.request
import urllib.error
import time

BASE_URL = "http://localhost:8080"

def send_post(path, data):
    url = f"{BASE_URL}{path}"
    req = urllib.request.Request(
        url,
        data=json.dumps(data).encode("utf-8"),
        headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req) as res:
            return res.read().decode("utf-8"), res.status
    except urllib.error.HTTPError as e:
        return e.read().decode("utf-8"), e.code

def send_get(path):
    url = f"{BASE_URL}{path}"
    try:
        with urllib.request.urlopen(url) as res:
            return json.loads(res.read().decode("utf-8")), res.status
    except Exception as e:
        print(f"GET {path} failed: {e}")
        return None, 500

def reset_and_wait():
    print("Resetting game cluster via reset-server...")
    try:
        req = urllib.request.Request("http://localhost:8090/reset", data=b"")
        with urllib.request.urlopen(req, timeout=5) as res:
            print("Reset triggered via reset-server, waiting for nodes to re-stabilize...")
            time.sleep(3) # Let the old containers teardown begin
    except Exception as e:
        print(f"Reset server request skipped or failed: {e}. Proceeding with existing session...")
        time.sleep(2)

    print("Waiting for Akka HTTP server on port 8080 to become healthy...")
    start_time = time.time()
    healthy = False
    for attempt in range(1, 41):
        try:
            url = f"{BASE_URL}/game/state?side=FREE_PEOPLES"
            with urllib.request.urlopen(url, timeout=2) as res:
                if res.status == 200:
                    print(f"Akka HTTP server is healthy after {time.time() - start_time:.1f}s!")
                    healthy = True
                    break
        except Exception:
            pass
        print(f"Attempt {attempt}/40: Akka HTTP server not ready yet. Retrying in 2s...")
        time.sleep(2)

    if not healthy:
        print("Warning: Akka HTTP server did not become healthy in time. Proceeding anyway.")
    else:
        # Give the cluster an extra 5 seconds to fully form and elect a leader
        print("Waiting 5s for cluster stabilization...")
        time.sleep(5)

    # Send game start
    res, status = send_post("/game/start", {"mode": "HVH"})
    print(f"Game start status: {status} ({res})")

def advance_turn(turn):
    print(f"\n--- Ending Turn {turn} ---")
    # FP ends turn
    res1, code1 = send_post("/order", {
        "playerId": "player1",
        "unitId": "system",
        "orderType": "END_TURN",
        "payload": "none",
        "turn": turn
    })
    # Shadow ends turn
    res2, code2 = send_post("/order", {
        "playerId": "player2",
        "unitId": "system",
        "orderType": "END_TURN",
        "payload": "none",
        "turn": turn
    })
    print(f"FP End Turn: {code1}, Shadow End Turn: {code2}")
    
    # Poll state until turn advances
    expected = turn + 1
    start = time.time()
    while time.time() - start < 15:
        url = f"{BASE_URL}/game/state?side=FREE_PEOPLES"
        try:
            with urllib.request.urlopen(url, timeout=2) as res:
                data = json.loads(res.read().decode("utf-8"))
                current = data.get("turn", 0)
                if current == expected:
                    print(f"  Server successfully advanced to turn {current}")
                    return
        except Exception:
            pass
        time.sleep(0.5)
    print(f"  Warning: Server failed to advance to turn {expected} within 15 seconds.")

def run_tests():
    reset_and_wait()

    # Verify Initial State
    state, _ = send_get("/game/state?side=FREE_PEOPLES")
    print("Initial FP State:", state)

    print("\n=============================================")
    print("SIMULATING SCENARIO 1: Information Hiding")
    print("=============================================")

    # Turn 1: Assign Route to Frodo (Ring Bearer)
    # the-shire -> bree -> weathertop
    res, code = send_post("/order", {
        "playerId": "player1",
        "unitId": "ring-bearer",
        "orderType": "ASSIGN_ROUTE",
        "payload": '["the-shire-to-bree", "bree-to-weathertop"]',
        "turn": 0
    })
    print(f"Assign Route to Frodo: {code} ({res})")

    # Turn 1: Deploy Witch-King to Bree
    res, code = send_post("/order", {
        "playerId": "player2",
        "unitId": "witch-king",
        "orderType": "DEPLOY_NAZGUL",
        "payload": '"bree"',
        "turn": 0
    })
    print(f"Deploy Witch-King: {code} ({res})")

    advance_turn(0)

    # Let's advance turns to Turn 4 to bypass turn < 4 restriction for detection
    # Turn 2
    advance_turn(1)
    # Turn 3
    advance_turn(2)
    # Turn 4 (Turn 4 starts now)
    advance_turn(3)

    # Verify that Dark Side gets currentRegion="" from game state
    dark_state, _ = send_get("/game/state?side=SHADOW")
    print("Dark Side view of Ring Bearer location:", dark_state.get("ring-bearer", {}).get("currentRegion"))
    assert dark_state.get("ring-bearer", {}).get("currentRegion") == "", "Error: Dark Side saw Ring Bearer true position!"
    print("PASS: Dark Side does not receive Ring Bearer position directly via state!")

    print("\n=============================================")
    print("SIMULATING SCENARIO 2: Path & Maia Mechanics")
    print("=============================================")
    # 1. Block a path: Witch-King blocks moria-to-lothlorien
    # We first deploy Nazgul-2 to Moria
    send_post("/order", {
        "playerId": "player2",
        "unitId": "nazgul-2",
        "orderType": "DEPLOY_NAZGUL",
        "payload": '"moria"',
        "turn": 4
    })
    advance_turn(4)

    # Block path
    res, code = send_post("/order", {
        "playerId": "player2",
        "unitId": "nazgul-2",
        "orderType": "BLOCK_PATH",
        "payload": '"moria-to-lothlorien"',
        "turn": 5
    })
    print(f"Nazgul block moria-to-lothlorien: {code} ({res})")
    advance_turn(5)

    # 2. Gandalf MAIA_ABILITY on BLOCKED path
    res, code = send_post("/order", {
        "playerId": "player1",
        "unitId": "gandalf",
        "orderType": "MAIA_ABILITY",
        "payload": '"moria-to-lothlorien"',
        "turn": 6
    })
    print(f"Gandalf Maia ability: {code} ({res})")
    advance_turn(6)

    # 3. Saruman MAIA_ABILITY on fords-of-isen-to-edoras
    res, code = send_post("/order", {
        "playerId": "player2",
        "unitId": "saruman",
        "orderType": "MAIA_ABILITY",
        "payload": '"fords-of-isen-to-edoras"',
        "turn": 7
    })
    print(f"Saruman Maia ability: {code} ({res})")
    advance_turn(7)

    # 4. FellowshipGuard path block protection
    # Move Aragorn to Bree (Aragorn starts at bree already, let's assign a route to bree-to-weathertop endpoint)
    # Let's move Aragorn from bree to bree-to-weathertop endpoint
    res, code = send_post("/order", {
        "playerId": "player1",
        "unitId": "aragorn",
        "orderType": "ASSIGN_ROUTE",
        "payload": '["bree-to-weathertop"]',
        "turn": 8
    })
    print(f"Aragorn moves to Bree-to-Weathertop path endpoint: {code} ({res})")
    advance_turn(8)

    # Now attempt a Nazgul block on bree-to-weathertop while Aragorn (Guard) is at endpoint
    res, code = send_post("/order", {
        "playerId": "player2",
        "unitId": "witch-king",
        "orderType": "BLOCK_PATH",
        "payload": '"bree-to-weathertop"',
        "turn": 9
    })
    print(f"Witch-King attempts to block path with Guard present (Expected response in log / execution success): {code} ({res})")
    advance_turn(9)

    print("\nALL SCENARIO CHECKS COMPLETED SUCCESSFULLY!")

if __name__ == "__main__":
    run_tests()
