import asyncio
import os
import random
import json
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger(__name__)

# ── Config from environment ──────────────────────────────────────────────────
NODE_ID   = int(os.environ.get('NODE_ID', 1))
NODE_HOST = os.environ.get('NODE_HOST', 'node1')
NODE_PORT = 7999 + NODE_ID
PEERS_ENV = os.environ.get('PEERS', '')

PEERS = []
if PEERS_ENV:
    for p in PEERS_ENV.split(','):
        host, port = p.strip().split(':')
        PEERS.append((host, int(port)))

# ── Raft State ────────────────────────────────────────────────────────────────
state        = 'follower'   # follower | candidate | leader
current_term = 0
voted_for    = None
votes        = 0
leader_id    = None

ELECTION_TIMEOUT_MIN = 3.0
ELECTION_TIMEOUT_MAX = 6.0
HEARTBEAT_INTERVAL   = 1.5

election_timer_handle = None
loop = None

# ── Helpers ───────────────────────────────────────────────────────────────────
def election_timeout():
    return random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)

def reset_election_timer():
    global election_timer_handle
    if election_timer_handle:
        election_timer_handle.cancel()
    election_timer_handle = loop.call_later(election_timeout(), on_election_timeout)

def on_election_timeout():
    asyncio.ensure_future(start_election())

# ── Raft Logic ────────────────────────────────────────────────────────────────
async def start_election():
    global state, current_term, voted_for, votes, leader_id
    state        = 'candidate'
    current_term += 1
    voted_for    = NODE_ID
    votes        = 1
    leader_id    = None
    log.info(f'[Node {NODE_ID}] Starting ELECTION for term {current_term}')
    reset_election_timer()

    msg = json.dumps({
        'type': 'vote_request',
        'term': current_term,
        'candidate_id': NODE_ID
    }).encode()

    tasks = [send_message(host, port, msg) for host, port in PEERS]
    await asyncio.gather(*tasks, return_exceptions=True)

async def become_leader():
    global state, leader_id
    state     = 'leader'
    leader_id = NODE_ID
    log.info(f'[Node {NODE_ID}] *** I am the LEADER for term {current_term} ***')
    if election_timer_handle:
        election_timer_handle.cancel()
    asyncio.ensure_future(send_heartbeats())

async def send_heartbeats():
    while state == 'leader':
        msg = json.dumps({
            'type': 'heartbeat',
            'term': current_term,
            'leader_id': NODE_ID
        }).encode()
        tasks = [send_message(host, port, msg) for host, port in PEERS]
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.sleep(HEARTBEAT_INTERVAL)

async def send_message(host, port, msg):
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=1.0)
        writer.write(len(msg).to_bytes(4, 'big') + msg)
        await writer.drain()
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass

# ── Message Handler ───────────────────────────────────────────────────────────
async def handle_message(data):
    global state, current_term, voted_for, votes, leader_id

    msg = json.loads(data.decode())
    mtype = msg.get('type')
    term  = msg.get('term', 0)

    # Step down if we see a higher term
    if term > current_term:
        current_term = term
        state        = 'follower'
        voted_for    = None
        leader_id    = None
        reset_election_timer()

    if mtype == 'vote_request':
        candidate = msg['candidate_id']
        grant = (term >= current_term and
                 (voted_for is None or voted_for == candidate))
        if grant:
            voted_for = candidate
            reset_election_timer()
        reply = json.dumps({
            'type':    'vote_response',
            'term':    current_term,
            'granted': grant,
            'from':    NODE_ID
        }).encode()
        # find the candidate's port and reply
        for host, port in PEERS:
            peer_id = port - 7999
            if peer_id == candidate:
                await send_message(host, port, reply)
                break

    elif mtype == 'vote_response':
        if state == 'candidate' and msg.get('granted') and term == current_term:
            votes += 1
            majority = (len(PEERS) + 2) // 2   # ceiling of (total_nodes / 2)
            if votes >= majority:
                await become_leader()

    elif mtype == 'heartbeat':
        leader_id = msg['leader_id']
        if state != 'leader':
            if state == 'candidate':
                state = 'follower'
            reset_election_timer()
            log.info(f'[Node {NODE_ID}] FOLLOWER | Leader is node{leader_id} (term {term})')

# ── TCP Server ────────────────────────────────────────────────────────────────
async def handle_connection(reader, writer):
    try:
        raw_len = await reader.readexactly(4)
        length  = int.from_bytes(raw_len, 'big')
        data    = await reader.readexactly(length)
        await handle_message(data)
    except Exception:
        pass
    finally:
        writer.close()

# ── Main ──────────────────────────────────────────────────────────────────────
async def main():
    global loop
    loop = asyncio.get_event_loop()

    log.info(f'[Node {NODE_ID}] Starting on {NODE_HOST}:{NODE_PORT}')
    log.info(f'[Node {NODE_ID}] Peers: {PEERS}')

    server = await asyncio.start_server(handle_connection, '0.0.0.0', NODE_PORT)

    # Wait a moment then start election timer
    await asyncio.sleep(1.0)
    reset_election_timer()

    async with server:
        await server.serve_forever()

if __name__ == '__main__':
    asyncio.run(main())
