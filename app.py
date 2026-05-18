from flask import Flask, request, jsonify
import redis, json, os

app = Flask(__name__)
r = redis.Redis(host="redis-master", port=6379)

@app.route("/job", methods=["POST"])
def submit_job():
    data = request.json
    r.rpush("jobs", json.dumps(data))
    return jsonify({"status": "queued", "data": data}), 202

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)