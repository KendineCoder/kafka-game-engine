import requests

def find_turn():
    for turn in range(1, 20):
        order = {
            'playerId': 'player1',
            'unitId': 'ring-bearer',
            'orderType': 'ASSIGN_ROUTE',
            'payload': '["shire-to-bree", "bree-to-weathertop"]',
            'turn': turn
        }
        res = requests.post('http://localhost:8080/order', json=order)
        if res.status_code == 202:
            print(f'SUCCESS! Current turn is {turn}')
            return turn
        elif res.text != 'WRONG_TURN':
            print(f'Turn {turn} gave {res.text}')
    print('Could not find turn')

find_turn()
