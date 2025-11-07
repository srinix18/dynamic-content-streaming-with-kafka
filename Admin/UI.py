"""
Admin Web UI for Kafka Dynamic Stream
Flask application with admin interface for topic management only.
"""

import sys
import os
import json
from flask import Flask, render_template_string, jsonify, request

# Add parent directory to path
sys.path.append(os.path.dirname(os.path.dirname(__file__)))
from admin.db_setup import (
    get_all_topics,
    get_topics_by_status,
    get_all_subscriptions,
    initialize_database,
    update_topic_status,
)

# Initialize Flask app
app = Flask(__name__)
app.secret_key = 'kafka-dynamic-stream-secret-key-2024'


# Load configuration
def load_config():
    config_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'config.json')
    with open(config_path, 'r') as f:
        return json.load(f)

config = load_config()


# =======================
# HTML Template
# =======================
HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kafka Dynamic Stream - Admin Dashboard</title>
    <style>
        body {
            font-family: 'Segoe UI', sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            margin: 0;
            padding: 20px;
            min-height: 100vh;
        }
        .container {
            max-width: 1200px;
            margin: auto;
        }
        header {
            background: white;
            padding: 20px;
            border-radius: 10px;
            text-align: center;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            margin-bottom: 20px;
        }
        h1 {
            margin: 0;
            color: #333;
        }
        .card {
            background: white;
            padding: 25px;
            border-radius: 10px;
            margin-bottom: 20px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }
        .topic-item {
            background: #f9f9f9;
            padding: 15px;
            border-radius: 8px;
            border-left: 4px solid #667eea;
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 10px;
        }
        .btn {
            padding: 10px 15px;
            border: none;
            border-radius: 6px;
            cursor: pointer;
            color: white;
            font-weight: bold;
        }
        .btn-success { background: #28a745; }
        .btn-danger { background: #dc3545; }
        .btn-warning { background: #ffc107; color: #333; }
        .status-badge {
            padding: 4px 10px;
            border-radius: 15px;
            font-size: 0.8em;
            font-weight: bold;
        }
        .status-active { background: #28a745; color: white; }
        .status-pending { background: #ffc107; color: #333; }
        .status-rejected { background: #dc3545; color: white; }
        .status-deactivated { background: #6c757d; color: white; }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>🚀 Kafka Dynamic Stream</h1>
            <p>Admin Dashboard - Topic Management</p>
        </header>

        <div class="card">
            <h2>Pending Topics</h2>
            <div id="pending-topics"></div>
        </div>

        <div class="card">
            <h2>All Topics</h2>
            <div id="all-topics"></div>
        </div>

        <div class="card">
            <h2>System Statistics</h2>
            <div id="system-stats"></div>
        </div>
    </div>

    <script>
        async function loadPendingTopics() {
            const res = await fetch('/api/topics/pending');
            const topics = await res.json();
            const container = document.getElementById('pending-topics');
            if (topics.length === 0) {
                container.innerHTML = '<p>No pending topics</p>';
                return;
            }
            container.innerHTML = topics.map(t => `
                <div class="topic-item">
                    <div>
                        <strong>${t.topic_name}</strong><br>
                        <small>Created: ${t.created_at}</small>
                    </div>
                    <div>
                        <button class="btn btn-success" onclick="approve('${t.topic_name}')">Approve</button>
                        <button class="btn btn-danger" onclick="reject('${t.topic_name}')">Reject</button>
                    </div>
                </div>
            `).join('');
        }

        async function loadAllTopics() {
            const res = await fetch('/api/topics/all');
            const topics = await res.json();
            const container = document.getElementById('all-topics');
            container.innerHTML = topics.map(t => `
                <div class="topic-item">
                    <div>
                        <strong>${t.topic_name}</strong><br>
                        <small>Status: <span class="status-badge status-${t.status}">${t.status}</span></small>
                    </div>
                    ${t.status === 'active' ? `<button class="btn btn-warning" onclick="deactivate('${t.topic_name}')">Deactivate</button>` : ''}
                </div>
            `).join('');
        }

        async function loadStats() {
            const res = await fetch('/api/stats');
            const s = await res.json();
            document.getElementById('system-stats').innerHTML = `
                <p><b>Total Topics:</b> ${s.total_topics}</p>
                <p><b>Active Topics:</b> ${s.active_topics}</p>
                <p><b>Pending Topics:</b> ${s.pending_topics}</p>
                <p><b>Total Subscriptions:</b> ${s.total_subscriptions}</p>
            `;
        }

        async function approve(name) {
            const res = await fetch('/api/admin/approve', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({topic_name:name})});
            alert((await res.json()).message);
            refresh();
        }

        async function reject(name) {
            const res = await fetch('/api/admin/reject', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({topic_name:name})});
            alert((await res.json()).message);
            refresh();
        }

        async function deactivate(name) {
            if (!confirm('Deactivate this topic?')) return;
            const res = await fetch('/api/admin/deactivate', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({topic_name:name})});
            alert((await res.json()).message);
            refresh();
        }

        function refresh() {
            loadPendingTopics();
            loadAllTopics();
            loadStats();
        }

        refresh();
        setInterval(refresh, 5000);
    </script>
</body>
</html>
"""

# =======================
# Flask API routes
# =======================

@app.route('/')
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route('/api/topics/all')
def get_all_topics_api():
    topics = get_all_topics()
    return jsonify([{
        'topic_name': t['name'],
        'status': t['status'],
        'created_at': str(t['created_at'])
    } for t in topics])


@app.route('/api/topics/pending')
def get_pending_topics():
    topics = get_topics_by_status('pending')
    return jsonify([{
        'topic_name': t['name'],
        'status': t['status'],
        'created_at': str(t['created_at'])
    } for t in topics])


@app.route('/api/stats')
def get_stats():
    all_topics = get_all_topics()
    active_topics = get_topics_by_status('active')
    pending_topics = get_topics_by_status('pending')
    subs = get_all_subscriptions()
    return jsonify({
        'total_topics': len(all_topics),
        'active_topics': len(active_topics),
        'pending_topics': len(pending_topics),
        'total_subscriptions': len(subs)
    })


@app.route('/api/admin/approve', methods=['POST'])
def approve_topic():
    data = request.json
    topic = data.get('topic_name')
    try:
        update_topic_status(topic, 'active')
        return jsonify({'success': True, 'message': f'Topic {topic} approved successfully!'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})


@app.route('/api/admin/reject', methods=['POST'])
def reject_topic():
    data = request.json
    topic = data.get('topic_name')
    try:
        update_topic_status(topic, 'rejected')
        return jsonify({'success': True, 'message': f'Topic {topic} rejected!'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})


@app.route('/api/admin/deactivate', methods=['POST'])
def deactivate_topic():
    data = request.json
    topic = data.get('topic_name')
    try:
        update_topic_status(topic, 'deactivated')
        return jsonify({'success': True, 'message': f'Topic {topic} deactivated!'})
    except Exception as e:
        return jsonify({'success': False, 'message': str(e)})


# =======================
# Main Entry
# =======================
def main():
    print("🚀 Kafka Dynamic Stream Admin UI Starting...")
    initialize_database()
    app.run(host='0.0.0.0', port=8080, debug=False)


if __name__ == '__main__':
    main()
