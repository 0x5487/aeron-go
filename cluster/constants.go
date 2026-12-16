package cluster

import "fmt"

const (
	SBEHeaderLength            = 8
	SessionMessageHeaderLength = 24
)

type Role int32

const (
	Follower  Role = 0
	Candidate      = 1
	Leader         = 2
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", int32(r))
	}
}

const (
	ClusterSchemaId                 = 111
	ClusterSchemaVersion            = 8
	SessionMessageHeaderTemplateId  = 1
	SessionEventTemplateId          = 2
	SessionCloseRequestTemplateId   = 4
	SessionKeepAliveTemplateId      = 5
	NewLeaderEventTemlateId         = 6
	ChallengeTemplateId             = 7
	timerEventTemplateId            = 20
	sessionOpenTemplateId           = 21
	sessionCloseTemplateId          = 22
	clusterActionReqTemplateId      = 23
	newLeadershipTermTemplateId     = 24
	membershipChangeTemplateId      = 25
	scheduleTimerTemplateId         = 31
	cancelTimerTemplateId           = 32
	joinLogTemplateId               = 40
	serviceTerminationPosTemplateId = 42
	snapshotMarkerTemplateId        = 100
	clientSessionTemplateId         = 102
)

const SessionMessageHdrBlockLength = 24
