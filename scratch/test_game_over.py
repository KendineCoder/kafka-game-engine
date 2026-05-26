import json
import urllib.request
import urllib.error
import time
import threading

BASE_URL = "http://localhost:8080"
events_received = []
listening = True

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

def get_current_turn():
    """Query /game/state to find the actual current turn."""
    url = f"{BASE_URL}/game/state?side=SHADOW"
    try:
        with urllib.request.urlopen(url, timeout=5) as res:
            data = json.loads(res.read().decode("utf-8"))
            turn = data.get("turn", 0)
            print(f"  Current server turn: {turn}")
            return turn
    except Exception as e:
        print(f"  Could not get turn: {e}, defaulting to 0")
        return 0

def sse_listener(start_turn):
    """Listen for SSE events, ignoring stale events from before start_turn."""
    global listening
    url = f"{BASE_URL}/events?side=SHADOW"
    print(f"SSE Listener started (ignoring events for turns <= {start_turn})...")
    try:
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req) as res:
            while listening:
                line = res.readline().decode("utf-8").strip()
                if not line:
                    continue
                if line.startswith("data:"):
                    data_str = line[5:].strip()
                    if data_str:
                        try:
                            event = json.loads(data_str)
                            evt_type = event.get("type")
                            # Skip stale WorldStateSnapshot events from previous runs
                            if evt_type == "WorldStateSnapshot":
                                evt_turn = event.get("data", {}).get("turn", 0)
                                if evt_turn <= start_turn:
                                    print(f"  [SSE SKIP stale] {evt_type} turn={evt_turn}")
                                    continue
                            print(f"[SSE Event Received] {evt_type}: {event}")
                            events_received.append(event)
                        except Exception as parse_err:
                            print("Parse error:", parse_err)
    except Exception as e:
        print("SSE connection closed or failed:", e)

def wait_for_healthy():
    print("Waiting for Akka HTTP server on port 8080 to become healthy...")
    start_time = time.time()
    for attempt in range(1, 41):
        try:
            url = f"{BASE_URL}/game/state?side=FREE_PEOPLES"
            with urllib.request.urlopen(url, timeout=2) as res:
                if res.status == 200:
                    print(f"Akka HTTP server is healthy after {time.time() - start_time:.1f}s!")
                    return True
        except Exception:
            pass
        time.sleep(2)
    print("Warning: Akka HTTP server did not become healthy in time.")
    return False

def advance_turn(turn):
    print(f"\n--- Ending Turn {turn} ---")
    body1, s1 = send_post("/order", {
        "playerId": "player1",
        "unitId": "system",
        "orderType": "END_TURN",
        "payload": "none",
        "turn": turn
    })
    body2, s2 = send_post("/order", {
        "playerId": "player2",
        "unitId": "system",
        "orderType": "END_TURN",
        "payload": "none",
        "turn": turn
    })
    print(f"  p1 END_TURN -> {s1}: {body1.strip()}")
    print(f"  p2 END_TURN -> {s2}: {body2.strip()}")
    time.sleep(2.5)

def test_shadow_win():
    global listening
    print("\n=============================================")
    print("TESTING SHADOW WIN (NAZGUL CAPTURES FRODO)")
    print("=============================================")

    # Ensure cluster is healthy
    if not wait_for_healthy():
        raise RuntimeError("Cluster not healthy, aborting.")

    # Start a fresh game
    print("Starting game (HVH mode)...")
    for attempt in range(1, 11):
        try:
            body, status = send_post("/game/start", {"mode": "HVH"})
            print(f"  /game/start -> status={status}, body={body}")
            break
        except Exception as e:
            print(f"  /game/start attempt {attempt} failed: {e}. Retrying in 3s...")
            time.sleep(3)
    time.sleep(1)

    # Query the actual current turn (game/start may not reset to 0)
    print("Querying actual current turn...")
    base_turn = get_current_turn()

    # Start SSE listener AFTER we know the base turn
    # It will skip WorldStateSnapshot events at or before base_turn
    t = threading.Thread(target=sse_listener, args=(base_turn,), daemon=True)
    t.start()
    time.sleep(1)

    # Deploy Witch-King to the-shire (where Frodo starts) using the ACTUAL current turn
    print(f"Deploying Witch-King to the-shire at turn={base_turn}...")
    body, status = send_post("/order", {
        "playerId": "player2",
        "unitId": "witch-king",
        "orderType": "DEPLOY_NAZGUL",
        "payload": '"the-shire"',
        "turn": base_turn
    })
    print(f"  DEPLOY_NAZGUL -> status={status}, body={body}")

    # Advance turns until we hit turn base_turn+4 (detection fires at turn >= 4)
    # We need: isExposed=True AND nazgulInSameRegion=True at the same WorldStateActor.ProcessTurn call
    target_turn = max(4, base_turn + 1)
    print(f"\nAdvancing from turn {base_turn} to turn {target_turn} (detection + capture fires at >= 4)...")
    current = base_turn
    while current < target_turn:
        advance_turn(current)
        current += 1

    # One final turn advance to make sure detection fires (turn >= 4)
    if current < 4:
        while current < 4:
            advance_turn(current)
            current += 1

    print(f"\nFinal turn advance at turn={current} to trigger GameOver check...")
    advance_turn(current)

    # Wait for SSE to propagate
    time.sleep(5)

    # Stop listener
    listening = False

    # Verify GameOver
    game_over_events = [e for e in events_received if e.get("type") == "GameOver"]
    print(f"\nCaptured GameOver events: {game_over_events}")
    all_events = [e.get("type") for e in events_received]
    print(f"All SSE event types received: {all_events}")

    assert len(game_over_events) > 0, "Error: Did not receive GameOver event via SSE!"
    go_evt = game_over_events[0]
    assert go_evt.get("winner") == "SHADOW", f"Error: Winner is not SHADOW, got: {go_evt.get('winner')}"
    print(f"\nPASS: Game over! Cause: {go_evt.get('cause')}, Winner: {go_evt.get('winner')}")

if __name__ == "__main__":
    test_shadow_win()
