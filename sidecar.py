from flask import Flask, request, jsonify
import socket
import threading
import json

app = Flask(__name__)

UDP_IP = "127.0.0.1"
UDP_TX_PORT = 9876 # Port where C Engine listens for commands
UDP_RX_PORT = 9877 # Port where C Engine broadcasts its state

engine_state = {}

def state_listener():
    global engine_state
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((UDP_IP, UDP_RX_PORT))
    while True:
        try:
            data, _ = sock.recvfrom(8192)
            engine_state = json.loads(data.decode('utf-8'))
        except Exception:
            pass

@app.route('/api/status', methods=['GET'])
def get_status():
    return jsonify(engine_state)

@app.route('/api/command', methods=['POST'])
def handle_command():
    data = request.json
    action = data.get('action')
    cmd_str = None

    # Exact string translation for the C Engine's sscanf parser
    if action == "OFFSET":
        cmd_str = f"OFFSET {data.get('id')} {data.get('value')}"
    elif action == "VOLUME":
        cmd_str = f"VOLUME {data.get('mac')} {data.get('value')}"
    elif action == "SCAN":
        cmd_str = "SCAN"
    elif action == "CALIBRATE":
        cmd_str = "CALIBRATE"
    elif action == "ADD":
        cmd_str = f"ADD {data.get('mac')} {data.get('name')}"

    if cmd_str:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.sendto(cmd_str.encode('utf-8'), (UDP_IP, UDP_TX_PORT))
        sock.close()
        return jsonify({"status": "success"}), 200
    
    return jsonify({"error": "invalid command"}), 400

if __name__ == '__main__':
    threading.Thread(target=state_listener, daemon=True).start()
    app.run(host='0.0.0.0', port=5000)