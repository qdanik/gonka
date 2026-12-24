package checks

import (
	"errors"
	"time"

	"devshard/host"
)

const (
	answerSilent      = "silent"
	answerUnsupported = "unsupported"

	askedByClient   = "client"
	askedByOperator = "operator"

	noHost        = ""
	operatorKeyID = ""

	stepInterval         = 30 * time.Second
	stepTimeout          = 2 * time.Minute
	callTimeout          = 20 * time.Second
	saveTimeout          = 10 * time.Second
	executorWait         = 10 * time.Minute
	verdictWait          = 10 * time.Minute
	videoVerdictWait     = 32 * time.Minute
	concurrentEscrows    = 4
	checksAtOnce         = 8
	silentCallsPerHost   = 2
	clientStartingChecks = 2
	answersPerCheck      = 4
)

var (
	answerTaken       = host.CheckAnswerTaken.String()
	answerCannotCheck = host.CheckAnswerCannotCheck.String()
)

// Why a check was not opened: no such answer, no session here, or the client's checks of this executor are used up.
var (
	ErrUnknownAnswer     = errors.New("no such answer")
	ErrUnknownEscrow     = errors.New("escrow is not open here")
	ErrClientBudgetSpent = errors.New("no requested checks left for this host's answers; further answers from it allow more")
)
