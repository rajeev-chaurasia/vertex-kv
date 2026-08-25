"""
VertexKV Dashboard Backend

A Flask server that provides:
1. Real-time cluster status monitoring
2. Key-value operations (Put/Get/Delete)
3. Test scenarios for visualization
"""

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS
import grpc
import os
import sys
import time
import threading
from datetime import datetime

# Add generated proto path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'proto_gen'))

# Import generated protobuf modules
try:
    import kv_service_pb2
    import kv_service_pb2_grpc
except ImportError as e:
    # Report the underlying reason. Swallowing it made a protobuf runtime
    # version mismatch look identical to "you forgot to run the generator",
    # and every node then showed up as offline with no explanation.
    print(f"Could not import generated protos: {e}")
    print("If the files are missing, run: python generate_protos.py")
    print("If they exist, check protobuf runtime version (see requirements.txt)")
    kv_service_pb2 = None
    kv_service_pb2_grpc = None

app = Flask(__name__, static_folder='static')
CORS(app)

def decode_value(val):
    """Decode protobuf bytes to string if needed"""
    if isinstance(val, bytes):
        return val.decode('utf-8', errors='replace')
    return val

def encode_value(val):
    """Encode string to bytes for protobuf"""
    if isinstance(val, str):
        return val.encode('utf-8')
    return val

# Configuration
NODES = {
    'node1': {'address': 'localhost:7071', 'id': 1},
    'node2': {'address': 'localhost:7072', 'id': 2},
    'node3': {'address': 'localhost:7073', 'id': 3},
}

# Activity log for the dashboard
activity_log = []
MAX_LOG_ENTRIES = 100

def log_activity(action, details, status="success"):
    """Add an entry to the activity log"""
    entry = {
        'timestamp': datetime.now().strftime('%H:%M:%S'),
        'action': action,
        'details': details,
        'status': status
    }
    activity_log.insert(0, entry)
    if len(activity_log) > MAX_LOG_ENTRIES:
        activity_log.pop()

def get_kv_stub(node_address):
    """Create a gRPC stub for KVService"""
    if kv_service_pb2_grpc is None:
        return None
    channel = grpc.insecure_channel(node_address)
    return kv_service_pb2_grpc.KVServiceStub(channel)

def check_node_status(node_name, node_info):
    """Check if a node is reachable and determine its role (leader/follower).

    Reads are linearizable: the server only answers a Get once it has confirmed
    it still holds a quorum, and refuses with FAILED_PRECONDITION otherwise. So
    the Get response alone identifies the role -- there is no need to probe with
    a write, which previously wrote a junk key into the store on every poll and,
    now that writes really do go through Raft, replicated it cluster-wide.
    """
    import time
    try:
        stub = get_kv_stub(node_info['address'])
        if stub is None:
            return {'status': 'offline', 'role': 'unknown', 'error': 'Proto not loaded'}

        start = time.time()
        request = kv_service_pb2.GetRequest(key="__status_check__")
        stub.Get(request, timeout=1.0)
        latency = (time.time() - start) * 1000

        # The read was served, so this node is the leader and confirmed it.
        return {'status': 'healthy', 'role': 'leader', 'latency_ms': round(latency, 1)}

    except grpc.RpcError as e:
        code = e.code()
        details = e.details() or ''

        if code == grpc.StatusCode.FAILED_PRECONDITION and 'Not leader' in details:
            # A healthy follower, declining to serve a linearizable read.
            return {'status': 'healthy', 'role': 'follower', 'latency_ms': 0}

        if code == grpc.StatusCode.UNAVAILABLE:
            if 'Could not confirm leadership' in details:
                # Reachable, but cannot reach a quorum -- a partitioned leader.
                return {'status': 'degraded', 'role': 'candidate',
                        'error': 'No quorum'}
            return {'status': 'offline', 'role': 'unknown', 'error': 'Node unreachable'}

        if code == grpc.StatusCode.DEADLINE_EXCEEDED:
            return {'status': 'slow', 'role': 'unknown', 'error': 'Timeout'}

        return {'status': 'healthy', 'role': 'unknown', 'latency_ms': 0}

    except Exception as e:
        return {'status': 'offline', 'role': 'unknown', 'error': str(e)[:50]}


def find_leader_address():
    """Return the address of the current leader, or None.

    Every operation used to be sent to node1 on the assumption that it was the
    leader. It is not, after any failover -- including the one the dashboard's
    own Leader Failover scenario triggers -- so each request has to find the
    leader rather than guess.
    """
    for node_name, node_info in NODES.items():
        status = check_node_status(node_name, node_info)
        if status.get('role') == 'leader':
            return node_info['address']
    return None


def get_leader_stub():
    """Stub for the current leader. Returns (stub, error_message)."""
    address = find_leader_address()
    if address is None:
        return None, 'No leader available (cluster may be electing)'
    stub = get_kv_stub(address)
    if stub is None:
        return None, 'gRPC not available'
    return stub, None


# ============ API Routes ============

@app.route('/')
def index():
    """Serve the dashboard"""
    return send_from_directory('static', 'index.html')

@app.route('/api/cluster/status')
def cluster_status():
    """Get the status of all nodes in the cluster"""
    status = {}
    for node_name, node_info in NODES.items():
        node_status = check_node_status(node_name, node_info)
        status[node_name] = {
            'id': node_info['id'],
            'address': node_info['address'],
            **node_status
        }
    return jsonify(status)

@app.route('/api/activity')
def get_activity():
    """Get recent activity log"""
    return jsonify(activity_log[:50])

@app.route('/api/kv/put', methods=['POST'])
def put_key():
    """Put a key-value pair"""
    data = request.json
    key = data.get('key', '')
    value = data.get('value', '')
    
    if not key:
        return jsonify({'success': False, 'error': 'Key is required'}), 400
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'success': False, 'error': err}), 503
        
        req = kv_service_pb2.PutRequest(key=key, value=encode_value(value))
        start = time.time()
        response = stub.Put(req, timeout=5.0)
        latency = (time.time() - start) * 1000
        
        log_activity('PUT', f'{key} = {value[:50]}...', 'success')
        return jsonify({
            'success': response.success,
            'latency_ms': round(latency, 2)
        })
    except grpc.RpcError as e:
        error_msg = str(e.details()) if hasattr(e, 'details') else str(e)
        log_activity('PUT', f'{key} (FAILED: {error_msg})', 'error')
        return jsonify({'success': False, 'error': error_msg}), 500

@app.route('/api/kv/get', methods=['POST'])
def get_key():
    """Get a value by key"""
    data = request.json
    key = data.get('key', '')
    
    if not key:
        return jsonify({'found': False, 'error': 'Key is required'}), 400
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'found': False, 'error': err}), 503
        
        req = kv_service_pb2.GetRequest(key=key)
        start = time.time()
        response = stub.Get(req, timeout=5.0)
        latency = (time.time() - start) * 1000
        
        log_activity('GET', f'{key} → {decode_value(response.value)[:50] if response.found else "(not found)"}', 
                     'success' if response.found else 'warning')
        return jsonify({
            'found': response.found,
            'value': decode_value(response.value) if response.found else None,
            'latency_ms': round(latency, 2)
        })
    except grpc.RpcError as e:
        error_msg = str(e.details()) if hasattr(e, 'details') else str(e)
        log_activity('GET', f'{key} (FAILED: {error_msg})', 'error')
        return jsonify({'found': False, 'error': error_msg}), 500

@app.route('/api/kv/delete', methods=['POST'])
def delete_key():
    """Delete a key"""
    data = request.json
    key = data.get('key', '')
    
    if not key:
        return jsonify({'success': False, 'error': 'Key is required'}), 400
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'success': False, 'error': err}), 503
        
        req = kv_service_pb2.DeleteRequest(key=key)
        start = time.time()
        response = stub.Delete(req, timeout=5.0)
        latency = (time.time() - start) * 1000
        
        log_activity('DELETE', key, 'success')
        return jsonify({
            'success': response.success,
            'latency_ms': round(latency, 2)
        })
    except grpc.RpcError as e:
        error_msg = str(e.details()) if hasattr(e, 'details') else str(e)
        log_activity('DELETE', f'{key} (FAILED: {error_msg})', 'error')
        return jsonify({'success': False, 'error': error_msg}), 500

# ============ Test Scenarios ============

@app.route('/api/test/basic-crud', methods=['POST'])
def test_basic_crud():
    """Run a basic CRUD test scenario"""
    results = []
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'success': False, 'error': err}), 503
        
        # PUT
        key = f"test:crud:{int(time.time())}"
        value = "Hello, VertexKV!"
        req = kv_service_pb2.PutRequest(key=key, value=encode_value(value))
        start = time.time()
        stub.Put(req, timeout=5.0)
        results.append({'op': 'PUT', 'key': key, 'latency_ms': round((time.time()-start)*1000, 2)})
        
        # GET
        req = kv_service_pb2.GetRequest(key=key)
        start = time.time()
        resp = stub.Get(req, timeout=5.0)
        results.append({'op': 'GET', 'key': key, 'value': decode_value(resp.value), 'latency_ms': round((time.time()-start)*1000, 2)})
        
        # DELETE
        req = kv_service_pb2.DeleteRequest(key=key)
        start = time.time()
        stub.Delete(req, timeout=5.0)
        results.append({'op': 'DELETE', 'key': key, 'latency_ms': round((time.time()-start)*1000, 2)})
        
        # Verify deleted
        req = kv_service_pb2.GetRequest(key=key)
        resp = stub.Get(req, timeout=5.0)
        results.append({'op': 'VERIFY_DELETED', 'found': resp.found})
        
        log_activity('TEST', 'Basic CRUD test completed', 'success')
        return jsonify({'success': True, 'results': results})
    except Exception as e:
        log_activity('TEST', f'Basic CRUD test failed: {str(e)}', 'error')
        return jsonify({'success': False, 'error': str(e), 'results': results}), 500

@app.route('/api/test/batch-write', methods=['POST'])
def test_batch_write():
    """Write multiple keys to test throughput"""
    data = request.json
    count = min(data.get('count', 100), 1000)  # Cap at 1000
    
    results = {'total': count, 'successful': 0, 'failed': 0, 'latencies': []}
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'success': False, 'error': err}), 503
        
        start_time = time.time()
        
        for i in range(count):
            key = f"batch:{int(time.time())}:{i}"
            value = f"value_{i}_" + "x" * 100  # ~100 byte values
            
            try:
                req = kv_service_pb2.PutRequest(key=key, value=encode_value(value))
                op_start = time.time()
                stub.Put(req, timeout=5.0)
                results['latencies'].append(round((time.time() - op_start) * 1000, 2))
                results['successful'] += 1
            except:
                results['failed'] += 1
        
        total_time = time.time() - start_time
        results['total_time_ms'] = round(total_time * 1000, 2)
        results['ops_per_second'] = round(results['successful'] / total_time, 2)
        results['avg_latency_ms'] = round(sum(results['latencies']) / len(results['latencies']), 2) if results['latencies'] else 0
        
        log_activity('TEST', f'Batch write: {results["successful"]}/{count} @ {results["ops_per_second"]} ops/s', 'success')
        return jsonify({'success': True, **results})
    except Exception as e:
        log_activity('TEST', f'Batch write failed: {str(e)}', 'error')
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/test/consistency', methods=['POST'])
def test_consistency():
    """Test data consistency across reads"""
    results = []
    
    try:
        stub, err = get_leader_stub()
        if stub is None:
            return jsonify({'success': False, 'error': err}), 503
        
        # Write a key
        key = f"consistency:{int(time.time())}"
        value = "initial_value"
        
        req = kv_service_pb2.PutRequest(key=key, value=encode_value(value))
        stub.Put(req, timeout=5.0)
        results.append({'step': 1, 'action': 'PUT', 'key': key, 'value': value})
        
        # Read it back multiple times
        for i in range(5):
            req = kv_service_pb2.GetRequest(key=key)
            resp = stub.Get(req, timeout=5.0)
            resp_value = decode_value(resp.value)
            results.append({
                'step': i + 2,
                'action': 'GET',
                'key': key,
                'value': resp_value,
                'consistent': resp_value == value
            })
        
        # Update the value
        new_value = "updated_value"
        req = kv_service_pb2.PutRequest(key=key, value=encode_value(new_value))
        stub.Put(req, timeout=5.0)
        results.append({'step': 7, 'action': 'UPDATE', 'key': key, 'value': new_value})
        
        # Read again
        req = kv_service_pb2.GetRequest(key=key)
        resp = stub.Get(req, timeout=5.0)
        resp_value = decode_value(resp.value)
        results.append({
            'step': 8,
            'action': 'GET',
            'key': key,
            'value': resp_value,
            'consistent': resp_value == new_value
        })
        
        log_activity('TEST', 'Consistency test completed', 'success')
        return jsonify({'success': True, 'results': results})
    except Exception as e:
        log_activity('TEST', f'Consistency test failed: {str(e)}', 'error')
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/clear-activity', methods=['POST'])
def clear_activity():
    """Clear the activity log"""
    global activity_log
    activity_log = []
    return jsonify({'success': True})

# ============ Node Control & Raft Visualization ============

@app.route('/api/node/stop/<node_name>', methods=['POST'])
def stop_node(node_name):
    """Stop a node container to trigger leader election"""
    import subprocess
    
    container_name = f"vertex-{node_name}"
    try:
        result = subprocess.run(
            ['docker', 'stop', container_name],
            capture_output=True, text=True, timeout=10
        )
        if result.returncode == 0:
            log_activity('RAFT', f'Stopped {node_name} - election will begin', 'warning')
            return jsonify({'success': True, 'message': f'{node_name} stopped'})
        else:
            return jsonify({'success': False, 'error': result.stderr}), 500
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/node/start/<node_name>', methods=['POST'])
def start_node(node_name):
    """Start a node container"""
    import subprocess
    
    container_name = f"vertex-{node_name}"
    try:
        result = subprocess.run(
            ['docker', 'start', container_name],
            capture_output=True, text=True, timeout=10
        )
        if result.returncode == 0:
            log_activity('RAFT', f'Started {node_name} - will rejoin cluster', 'success')
            return jsonify({'success': True, 'message': f'{node_name} started'})
        else:
            return jsonify({'success': False, 'error': result.stderr}), 500
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/raft/logs')
def get_raft_logs():
    """Get recent Raft-related logs from all nodes"""
    import subprocess
    
    raft_events = []
    
    for node_name in ['node1', 'node2', 'node3']:
        container_name = f"vertex-{node_name}"
        try:
            result = subprocess.run(
                ['docker', 'logs', '--tail', '30', container_name],
                capture_output=True, text=True, timeout=5
            )
            logs = result.stdout + result.stderr
            
            # Parse Raft-related events
            for line in logs.split('\n'):
                if any(kw in line for kw in ['LEADER', 'election', 'vote', 'Granted', 'term', 'candidate']):
                    # Extract timestamp if present
                    parts = line.split(']')
                    if len(parts) >= 2:
                        timestamp = parts[0].replace('[', '').strip()
                        message = ']'.join(parts[1:]).strip()
                    else:
                        timestamp = ''
                        message = line
                    
                    event_type = 'election'
                    if 'LEADER' in line:
                        event_type = 'leader'
                    elif 'vote' in line.lower() or 'Granted' in line:
                        event_type = 'vote'
                    elif 'candidate' in line.lower():
                        event_type = 'candidate'
                    
                    raft_events.append({
                        'node': node_name,
                        'timestamp': timestamp,
                        'message': message,
                        'type': event_type
                    })
        except Exception as e:
            continue
    
    # Sort by timestamp
    raft_events.sort(key=lambda x: x.get('timestamp', ''), reverse=True)
    
    return jsonify(raft_events[:50])

@app.route('/api/test/leader-failover', methods=['POST'])
def test_leader_failover():
    """Trigger a leader failover test"""
    import subprocess
    
    results = []
    
    # Step 1: Find current leader
    current_leader = None
    for node_name, node_info in NODES.items():
        status = check_node_status(node_name, node_info)
        if status.get('role') == 'leader':
            current_leader = node_name
            break
    
    if not current_leader:
        return jsonify({'success': False, 'error': 'No leader found'}), 500
    
    results.append({
        'step': 1,
        'action': 'IDENTIFY_LEADER',
        'message': f'Current leader is {current_leader}'
    })
    log_activity('RAFT', f'Leader failover test started - current leader: {current_leader}', 'info')
    
    # Step 2: Stop the leader
    container_name = f"vertex-{current_leader}"
    try:
        # Use -t 1 for faster shutdown (1 second grace period)
        subprocess.run(['docker', 'stop', '-t', '1', container_name], timeout=15, check=False)
        results.append({
            'step': 2,
            'action': 'STOP_LEADER',
            'message': f'Stopped {current_leader} - election will trigger'
        })
        log_activity('RAFT', f'Stopped leader {current_leader}', 'warning')
    except Exception as e:
        return jsonify({'success': False, 'error': f'Failed to stop leader: {e}'}), 500
    
    # Step 3: Wait for election
    time.sleep(5)  # Wait for election timeout (increased for split-vote scenarios)
    results.append({
        'step': 3,
        'action': 'WAIT_ELECTION',
        'message': 'Waiting for election to complete (5s)...'
    })
    
    # Step 4: Find new leader
    new_leader = None
    for node_name, node_info in NODES.items():
        if node_name == current_leader:
            continue  # Skip stopped node
        status = check_node_status(node_name, node_info)
        if status.get('role') == 'leader':
            new_leader = node_name
            break
    
    if new_leader:
        results.append({
            'step': 4,
            'action': 'NEW_LEADER',
            'message': f'New leader elected: {new_leader}'
        })
        log_activity('RAFT', f'New leader elected: {new_leader}', 'success')
    else:
        results.append({
            'step': 4,
            'action': 'ELECTION_PENDING',
            'message': 'Election in progress or no leader yet'
        })
    
    # Step 5: Get election logs
    try:
        raft_logs = []
        for node_name in ['node1', 'node2', 'node3']:
            if node_name == current_leader:
                continue
            container = f"vertex-{node_name}"
            result = subprocess.run(
                ['docker', 'logs', '--tail', '10', container],
                capture_output=True, text=True, timeout=5
            )
            logs = result.stdout + result.stderr
            for line in logs.split('\n'):
                if any(kw in line for kw in ['LEADER', 'election', 'vote', 'Granted', 'term']):
                    raft_logs.append(f"[{node_name}] {line}")
        
        results.append({
            'step': 5,
            'action': 'RAFT_LOGS',
            'logs': raft_logs[-10:]
        })
    except Exception as e:
        pass
    
    # Step 6: Restart old leader
    try:
        subprocess.run(['docker', 'start', container_name], timeout=10)
        results.append({
            'step': 6,
            'action': 'RESTART_OLD_LEADER',
            'message': f'Restarted {current_leader} - will rejoin as follower'
        })
        log_activity('RAFT', f'Restarted {current_leader} as follower', 'success')
    except Exception as e:
        results.append({
            'step': 6,
            'action': 'RESTART_FAILED',
            'message': f'Failed to restart: {e}'
        })
    
    return jsonify({
        'success': True,
        'old_leader': current_leader,
        'new_leader': new_leader,
        'results': results
    })

if __name__ == '__main__':
    print("=" * 50)
    print("  VertexKV Dashboard Server")
    print("=" * 50)
    print(f"  Dashboard: http://localhost:8006")
    print(f"  API: http://localhost:8006/api/")
    print("=" * 50)
    app.run(host='0.0.0.0', port=8006, debug=True)
