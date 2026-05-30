package raft

import (
	"crypto/rand"
	"fmt"
	"log"
	"math/big"
	"sync"
	"sync/atomic"
	"time"
)

type RaftNode struct {
	mu sync.Mutex

	nodeID        string
	state         NodeState
	role          NodeRole
	raftState     RaftState
	peers         map[string]*Peer
	stateMachine  *StateMachine
	peerNodes     map[string]*RaftNode

	heartbeatInterval  time.Duration
	electionTimeout    time.Duration
	minElectionTimeout time.Duration
	maxElectionTimeout time.Duration

	electionTimer *time.Timer
	timerCh       chan time.Time

	heartbeatTicker *time.Ticker

	roleChangeCh chan struct{}
	stopCh       chan struct{}
	stopOnce     sync.Once

	leaderID atomic.Value
}

type Peer struct {
	ID         string
	Address    string
	NextIndex  int
	MatchIndex int
	LastSeen   time.Time
}

func NewRaftNode(nodeID string, heartbeatInterval, electionTimeout time.Duration,
	sm *StateMachine) *RaftNode {

	minTimeout := electionTimeout - electionTimeout/4
	maxTimeout := electionTimeout + electionTimeout/4
	if minTimeout < heartbeatInterval*2 {
		minTimeout = heartbeatInterval * 2
	}

	return &RaftNode{
		nodeID:             nodeID,
		state:              Follower,
		role:               RoleNormal,
		peers:              make(map[string]*Peer),
		peerNodes:          make(map[string]*RaftNode),
		stateMachine:       sm,
		heartbeatInterval:  heartbeatInterval,
		electionTimeout:    electionTimeout,
		minElectionTimeout: minTimeout,
		maxElectionTimeout: maxTimeout,
		timerCh:            make(chan time.Time, 1),
		roleChangeCh:       make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
		raftState: RaftState{
			CurrentTerm: 0,
			VotedFor:    "",
			Log:         make([]LogEntry, 0),
			CommitIndex: 0,
			LastApplied: 0,
		},
	}
}

func (rn *RaftNode) SetPeerNode(id string, node *RaftNode) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.peerNodes[id] = node
}

func (rn *RaftNode) Start() {
	rn.resetElectionTimer()
	go rn.run()
}

func (rn *RaftNode) run() {
	for {
		select {
		case <-rn.stopCh:
			return
		case <-rn.timerCh:
			rn.startElection()
		}
	}
}

func (rn *RaftNode) resetElectionTimer() {
	if rn.electionTimer != nil {
		rn.electionTimer.Stop()
	}

	select {
	case <-rn.timerCh:
	default:
	}

	timeout := rn.randomizedElectionTimeout()
	rn.electionTimer = time.AfterFunc(timeout, func() {
		select {
		case rn.timerCh <- time.Now():
		default:
		}
	})
}

func (rn *RaftNode) randomizedElectionTimeout() time.Duration {
	range_ := rn.maxElectionTimeout - rn.minElectionTimeout
	if range_ <= 0 {
		return rn.electionTimeout
	}
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(range_)))
	return rn.minElectionTimeout + time.Duration(n.Int64())
}

func (rn *RaftNode) startElection() {
	rn.mu.Lock()

	if rn.state == Leader {
		rn.mu.Unlock()
		return
	}

	rn.state = Candidate
	rn.raftState.CurrentTerm++
	rn.raftState.VotedFor = rn.nodeID
	rn.leaderID.Store("")

	lastLogIndex := len(rn.raftState.Log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = rn.raftState.Log[lastLogIndex].Term
	}

	term := rn.raftState.CurrentTerm
	voteReq := VoteRequest{
		Term:         term,
		CandidateID:  rn.nodeID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	peers := make([]string, 0, len(rn.peers))
	for id := range rn.peers {
		peers = append(peers, id)
	}

	peerNodeRefs := make(map[string]*RaftNode)
	for id, node := range rn.peerNodes {
		peerNodeRefs[id] = node
	}

	rn.resetElectionTimer()
	rn.mu.Unlock()

	log.Printf("[RAFT] Node %s starting election for term %d", rn.nodeID, term)

	votesReceived := 1
	totalNodes := len(peers) + 1
	majority := totalNodes/2 + 1

	if votesReceived >= majority {
		rn.mu.Lock()
		if rn.state == Candidate {
			rn.becomeLeader()
			rn.mu.Unlock()
			log.Printf("[RAFT] Node %s won election immediately (single node), term %d", rn.nodeID, term)
			go rn.heartbeatLoop()
			return
		}
		rn.mu.Unlock()
	}

	voteCh := make(chan VoteResponse, len(peers))

	for _, peerID := range peers {
		go func(pid string) {
			peerNode := peerNodeRefs[pid]
			if peerNode == nil {
				voteCh <- VoteResponse{Term: term, VoteGranted: false}
				return
			}
			resp := peerNode.HandleVoteRequestRPC(voteReq)
			voteCh <- resp
		}(peerID)
	}

	electionDeadline := time.After(rn.maxElectionTimeout)

	for i := 0; i < len(peers); i++ {
		select {
		case resp := <-voteCh:
			rn.mu.Lock()
			if resp.Term > rn.raftState.CurrentTerm {
				rn.raftState.CurrentTerm = resp.Term
				rn.state = Follower
				rn.raftState.VotedFor = ""
				rn.mu.Unlock()
				rn.resetElectionTimer()
				log.Printf("[RAFT] Node %s stepped down, discovered higher term %d", rn.nodeID, resp.Term)
				return
			}
			if resp.VoteGranted {
				votesReceived++
			}
			currentVotes := votesReceived
			rn.mu.Unlock()

			if currentVotes >= majority {
				rn.mu.Lock()
				if rn.state == Candidate {
					rn.becomeLeader()
					rn.mu.Unlock()
					log.Printf("[RAFT] Node %s won election with %d/%d votes, term %d", rn.nodeID, currentVotes, totalNodes, term)
					go rn.heartbeatLoop()
					return
				}
				rn.mu.Unlock()
			}

		case <-electionDeadline:
			rn.mu.Lock()
			rn.state = Follower
			rn.raftState.VotedFor = ""
			rn.mu.Unlock()
			rn.resetElectionTimer()
			log.Printf("[RAFT] Node %s election timed out for term %d", rn.nodeID, term)
			return

		case <-rn.stopCh:
			return
		}
	}

	if votesReceived < majority {
		rn.resetElectionTimer()
		log.Printf("[RAFT] Node %s election failed, got %d/%d votes, term %d", rn.nodeID, votesReceived, majority, term)
	}
}

func (rn *RaftNode) HandleVoteRequestRPC(req VoteRequest) VoteResponse {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if req.Term < rn.raftState.CurrentTerm {
		return VoteResponse{Term: rn.raftState.CurrentTerm, VoteGranted: false}
	}

	if req.Term > rn.raftState.CurrentTerm {
		rn.raftState.CurrentTerm = req.Term
		rn.raftState.VotedFor = ""
		rn.state = Follower
		rn.leaderID.Store("")
	}

	lastLogIndex := len(rn.raftState.Log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = rn.raftState.Log[lastLogIndex].Term
	}

	canVote := rn.raftState.VotedFor == "" || rn.raftState.VotedFor == req.CandidateID
	logOk := req.LastLogTerm > lastLogTerm || (req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

	if canVote && logOk {
		rn.raftState.VotedFor = req.CandidateID
		rn.resetElectionTimer()
		log.Printf("[RAFT] Node %s voted for %s in term %d", rn.nodeID, req.CandidateID, req.Term)
		return VoteResponse{Term: rn.raftState.CurrentTerm, VoteGranted: true}
	}

	return VoteResponse{Term: rn.raftState.CurrentTerm, VoteGranted: false}
}

func (rn *RaftNode) HandleAppendEntriesRPC(req AppendEntriesRequest) AppendEntriesResponse {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if req.Term < rn.raftState.CurrentTerm {
		return AppendEntriesResponse{Term: rn.raftState.CurrentTerm, Success: false}
	}

	if req.Term > rn.raftState.CurrentTerm {
		rn.raftState.CurrentTerm = req.Term
		rn.raftState.VotedFor = ""
	}

	if rn.state == Candidate && req.Term >= rn.raftState.CurrentTerm {
		rn.state = Follower
	}

	rn.leaderID.Store(req.LeaderID)
	rn.resetElectionTimer()

	if req.PrevLogIndex >= 0 {
		if req.PrevLogIndex >= len(rn.raftState.Log) {
			return AppendEntriesResponse{Term: rn.raftState.CurrentTerm, Success: false}
		}
		if rn.raftState.Log[req.PrevLogIndex].Term != req.PrevLogTerm {
			rn.raftState.Log = rn.raftState.Log[:req.PrevLogIndex]
			return AppendEntriesResponse{Term: rn.raftState.CurrentTerm, Success: false}
		}
	}

	for i, entry := range req.Entries {
		pos := req.PrevLogIndex + 1 + i
		if pos >= len(rn.raftState.Log) {
			rn.raftState.Log = append(rn.raftState.Log, entry)
		} else if rn.raftState.Log[pos].Term != entry.Term {
			rn.raftState.Log = rn.raftState.Log[:pos]
			rn.raftState.Log = append(rn.raftState.Log, entry)
		}
	}

	if req.LeaderCommit > rn.raftState.CommitIndex {
		lastNewEntry := req.PrevLogIndex + len(req.Entries)
		commitIdx := req.LeaderCommit
		if lastNewEntry < commitIdx {
			commitIdx = lastNewEntry
		}
		rn.raftState.CommitIndex = min(commitIdx, len(rn.raftState.Log)-1)
		if rn.raftState.CommitIndex < 0 {
			rn.raftState.CommitIndex = 0
		}
		rn.applyCommitted()
	}

	return AppendEntriesResponse{Term: rn.raftState.CurrentTerm, Success: true}
}

func (rn *RaftNode) becomeLeader() {
	rn.state = Leader
	rn.leaderID.Store(rn.nodeID)

	for id := range rn.peers {
		rn.peers[id].NextIndex = len(rn.raftState.Log)
		rn.peers[id].MatchIndex = 0
	}

	rn.role = RoleUpgradeLeader

	select {
	case rn.roleChangeCh <- struct{}{}:
	default:
	}
}

func (rn *RaftNode) heartbeatLoop() {
	rn.mu.Lock()
	rn.heartbeatTicker = time.NewTicker(rn.heartbeatInterval)
	rn.mu.Unlock()

	defer rn.heartbeatTicker.Stop()

	rn.sendHeartbeats()

	for {
		select {
		case <-rn.heartbeatTicker.C:
			rn.sendHeartbeats()
		case <-rn.stopCh:
			return
		}

		rn.mu.Lock()
		isLeader := rn.state == Leader
		rn.mu.Unlock()

		if !isLeader {
			return
		}
	}
}

func (rn *RaftNode) sendHeartbeats() {
	rn.mu.Lock()
	term := rn.raftState.CurrentTerm
	leaderID := rn.nodeID
	commitIndex := rn.raftState.CommitIndex

	peers := make([]*Peer, 0, len(rn.peers))
	for _, p := range rn.peers {
		peerCopy := *p
		peers = append(peers, &peerCopy)
	}

	peerNodeRefs := make(map[string]*RaftNode)
	for id, node := range rn.peerNodes {
		peerNodeRefs[id] = node
	}
	rn.mu.Unlock()

	for _, peer := range peers {
		go func(p *Peer) {
			rn.mu.Lock()
			prevLogIndex := p.NextIndex - 1
			prevLogTerm := 0
			if prevLogIndex >= 0 && prevLogIndex < len(rn.raftState.Log) {
				prevLogTerm = rn.raftState.Log[prevLogIndex].Term
			}

			var entries []LogEntry
			if p.NextIndex < len(rn.raftState.Log) {
				entries = make([]LogEntry, len(rn.raftState.Log[p.NextIndex:]))
				copy(entries, rn.raftState.Log[p.NextIndex:])
			}

			req := AppendEntriesRequest{
				Term:         term,
				LeaderID:     leaderID,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIndex,
			}
			peerNode := peerNodeRefs[p.ID]
			rn.mu.Unlock()

			var resp AppendEntriesResponse
			if peerNode != nil {
				resp = peerNode.HandleAppendEntriesRPC(req)
			} else {
				resp = AppendEntriesResponse{Term: term, Success: false}
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			if rn.state != Leader {
				return
			}

			if resp.Term > rn.raftState.CurrentTerm {
				rn.raftState.CurrentTerm = resp.Term
				rn.state = Follower
				rn.raftState.VotedFor = ""
				rn.role = RoleNormal
				rn.leaderID.Store("")
				rn.resetElectionTimer()
				log.Printf("[RAFT] Node %s stepped down from leader, discovered term %d", rn.nodeID, resp.Term)
				return
			}

			if resp.Success {
				rn.peers[p.ID].NextIndex = prevLogIndex + len(entries) + 1
				rn.peers[p.ID].MatchIndex = rn.peers[p.ID].NextIndex - 1
				rn.peers[p.ID].LastSeen = time.Now()
				rn.updateCommitIndex()
			} else {
				if rn.peers[p.ID].NextIndex > 0 {
					rn.peers[p.ID].NextIndex--
				}
			}
		}(peer)
	}
}

func (rn *RaftNode) updateCommitIndex() {
	for n := len(rn.raftState.Log) - 1; n > rn.raftState.CommitIndex; n-- {
		if n < 0 {
			break
		}
		if rn.raftState.Log[n].Term != rn.raftState.CurrentTerm {
			continue
		}

		matchCount := 1
		for _, p := range rn.peers {
			if p.MatchIndex >= n {
				matchCount++
			}
		}

		totalNodes := len(rn.peers) + 1
		if matchCount >= totalNodes/2+1 {
			rn.raftState.CommitIndex = n
			rn.applyCommitted()
			break
		}
	}
}

func (rn *RaftNode) applyCommitted() {
	for rn.raftState.LastApplied < rn.raftState.CommitIndex {
		rn.raftState.LastApplied++
		entry := rn.raftState.Log[rn.raftState.LastApplied]
		rn.stateMachine.Apply(entry)
	}
}

func (rn *RaftNode) AddPeer(id string, address string) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.peers[id] = &Peer{
		ID:         id,
		Address:    address,
		NextIndex:  len(rn.raftState.Log),
		MatchIndex: 0,
		LastSeen:   time.Now(),
	}
}

func (rn *RaftNode) RemovePeer(id string) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	delete(rn.peers, id)
	delete(rn.peerNodes, id)
}

func (rn *RaftNode) Propose(command string, data []byte) error {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state != Leader {
		return fmt.Errorf("not leader")
	}

	entry := LogEntry{
		Index:     len(rn.raftState.Log),
		Term:      rn.raftState.CurrentTerm,
		Command:   command,
		Data:      data,
		Timestamp: time.Now(),
	}

	rn.raftState.Log = append(rn.raftState.Log, entry)
	return nil
}

func (rn *RaftNode) GetState() NodeState {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.state
}

func (rn *RaftNode) GetRole() NodeRole {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.role
}

func (rn *RaftNode) GetLeaderID() string {
	if v := rn.leaderID.Load(); v != nil {
		if id, ok := v.(string); ok && id != "" {
			return id
		}
	}
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.state == Leader {
		return rn.nodeID
	}
	return ""
}

func (rn *RaftNode) IsUpgradeLeader() bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.role == RoleUpgradeLeader
}

func (rn *RaftNode) RoleChangeChan() <-chan struct{} {
	return rn.roleChangeCh
}

func (rn *RaftNode) Stop() {
	rn.stopOnce.Do(func() {
		close(rn.stopCh)
		if rn.electionTimer != nil {
			rn.electionTimer.Stop()
		}
	})
}

func (rn *RaftNode) GetElectionTimeout() time.Duration {
	return rn.electionTimeout
}

func (rn *RaftNode) GetHeartbeatInterval() time.Duration {
	return rn.heartbeatInterval
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
