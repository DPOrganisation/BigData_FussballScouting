import subprocess
from flask import Flask, request, jsonify

app = Flask(__name__)

@app.after_request
def add_cors(resp):
    resp.headers['Access-Control-Allow-Origin'] = '*'
    resp.headers['Access-Control-Allow-Headers'] = '*'
    return resp

@app.route('/ask')
def ask():
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify(answer='Bitte eine Frage eingeben. Tippe "Hilfe" fuer alle Befehle.')
    try:
        proc = subprocess.run(
            ['python3', '/workspace/agent/scout_agent.py'],
            input=q + '\n', capture_output=True, text=True, timeout=90,
        )
        ans = (proc.stdout or '').strip() or (proc.stderr or '').strip() or '(keine Ausgabe)'
    except Exception as e:
        ans = 'Fehler: ' + str(e)
    return jsonify(answer=ans)

@app.route('/health')
def health():
    return jsonify(ok=True)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5005)
