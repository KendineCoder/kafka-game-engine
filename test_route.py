import requests

try:
    print('Starting game...')
    res = requests.post('http://localhost:8080/game/start', json={'mode':'HVH'})
    print('Started:', res.status_code)

    print('Submitting ASSIGN_ROUTE...')
    order1 = {
        'playerId': 'player1',
        'unitId': 'ring-bearer',
        'orderType': 'ASSIGN_ROUTE',
        'payload': '["shire-to-bree", "bree-to-weathertop"]',
        'turn': 1
    }
    res1 = requests.post('http://localhost:8080/order', json=order1)
    print('Order 1 response:', res1.status_code, res1.text)

    print('Submitting END_TURN player1...')
    res2 = requests.post('http://localhost:8080/order', json={'playerId':'player1', 'unitId':'player1', 'orderType':'END_TURN', 'payload':'', 'turn': 1})
    print('Order 2 response:', res2.status_code, res2.text)

    print('Submitting END_TURN player2...')
    res3 = requests.post('http://localhost:8080/order', json={'playerId':'player2', 'unitId':'player2', 'orderType':'END_TURN', 'payload':'', 'turn': 1})
    print('Order 3 response:', res3.status_code, res3.text)

except Exception as e:
    print('Error:', e)
