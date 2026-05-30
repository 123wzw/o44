package raft

import (
	"time"
)

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

type NodeRole int

const (
	RoleNormal NodeRole = iota
	RoleUpgradeLeader
)

type LogEntry struct {
	Index     int
	Term      int
	Command   string
	Data      []byte
	Timestamp time.Time
}

type RaftState struct {
	CurrentTerm int
	VotedFor    string
	Log         []LogEntry
	CommitIndex int
	LastApplied int
}

type VoteRequest struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

type VoteResponse struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesRequest struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesResponse struct {
	Term    int
	Success bool
}
