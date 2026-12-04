"""
A service with a hard capacity limit, for the retry-storm experiment (Milestone 11 extension).

  POST /work     takes SERVICE_MS of one of CAPACITY workers; excess requests WAIT in a queue (like a real thread pool or accept backlog).
                 A client that has timed out and gone away does NOT cancel the work: the server still spends the time (wasted work).
  POST /admin    {"capacity": n}  change the number of workers at run time (n=1 simulates a slowdown / partial failure)
  GET  /stats    served, waiting now, max waiting
Env: PORT, CAPACITY (2), SERVICE_MS (10)
"""
import threading
import time

from flask import Flask, jsonify, request

from system.common.config import env_float, env_int

app = Flask(__name__)
SERVICE_S = env_float("SERVICE_MS", 10.0) / 1000.0
cv = threading.Condition()
state = {"limit": env_int("CAPACITY", 2), "busy": 0, "waiting": 0, "max_waiting": 0, "served": 0}


@app.route("/work", methods=["POST"])
def work():
    with cv:
        state["waiting"] += 1
        state["max_waiting"] = max(state["max_waiting"], state["waiting"])
        while state["busy"] >= state["limit"]:
            cv.wait()
        state["waiting"] -= 1
        state["busy"] += 1
    time.sleep(SERVICE_S)
    with cv:
        state["busy"] -= 1
        state["served"] += 1
        cv.notify()
    return jsonify({"ok": True})


@app.route("/admin", methods=["POST"])
def admin():
    d = request.get_json(force=True)
    with cv:
        if "capacity" in d:
            state["limit"] = int(d["capacity"])
            cv.notify_all()
        if d.get("reset"):
            state.update({"max_waiting": 0, "served": 0})
    return jsonify(dict(state))


@app.route("/stats")
def stats():
    with cv:
        return jsonify(dict(state))


@app.route("/health")
def health():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=env_int("PORT", 7700), threaded=True)
